use std::{
    collections::{HashMap, HashSet},
    env,
    io::{self, Read},
};

use mio::net::TcpListener;
use mio::{Events, Interest, Poll, Token};

use tracing::{debug, error, info, warn};
use tracing_subscriber::EnvFilter;

use server::client::Client;
use server::protocol;
use server::tokenmanager::TokenManager;

fn main() -> io::Result<()> {
    // set up tracing for logging
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();

    let args: Vec<String> = env::args().collect();
    if args.len() != 2 {
        error!("Invalid command arguments. Requires argument: <port>");
        info!("shutting down...");
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid command",
        ));
    }

    info!("server starting...");

    let address = match format!("0.0.0.0:{}", &args[1]).parse() {
        Ok(a) => a,
        Err(e) => {
            error!("failed to parse socket address");
            info!("shutting down...");
            return Err(io::Error::new(io::ErrorKind::InvalidInput, e));
        }
    };

    let mut server = match TcpListener::bind(address) {
        Ok(s) => s,
        Err(e) => {
            error!("failed to bind to address {address}");
            info!("shutting down...");
            return Err(e);
        }
    };

    let mut tokenmanager = TokenManager::new();

    let mut poll = match Poll::new() {
        Ok(poll) => poll,
        Err(e) => {
            error!("failed to create Poll instance: {:?}", e);
            info!("shutting down...");
            return Err(e);
        }
    };
    let mut events = Events::with_capacity(128);

    let listen_token = tokenmanager.allocate_token();
    if let Err(e) = poll
        .registry()
        .register(&mut server, listen_token, Interest::READABLE)
    {
        error!(
            "failed to register an the server listener to Poll instance: {:?}",
            e
        );
        info!("shutting down...");
        return Err(e);
    }

    let mut clients: HashMap<Token, Client> = HashMap::new();
    let mut available_channels = vec!["general"];

    loop {
        if let Err(e) = poll.poll(&mut events, None) {
            error!("failed to poll: {:?}", e);
            info!("shutting down...");
            return Err(e);
        }

        let mut inactive_clients: HashSet<Token> = HashSet::new();

        for event in events.iter() {
            // new client connection
            if event.token() == listen_token {
                let (socket, address) = match server.accept() {
                    Ok((s, a)) => (s, a),
                    Err(e) if e.kind() == io::ErrorKind::ConnectionAborted => {
                        warn!("client aborted connection: {:?}", e);
                        continue;
                    }
                    Err(e) => {
                        error!("failed to accept connection from client: {:?}", e);
                        info!("shutting down...");
                        return Err(e);
                    }
                };

                info!("Accepting connection from {}", address.to_string());

                // generate token to attach to client
                let mut client = Client::new(socket, address);
                let token = tokenmanager.allocate_token();

                if let Err(e) = poll.registry().register(
                    client.socket(),
                    token,
                    Interest::READABLE | Interest::WRITABLE,
                ) {
                    warn!("failed to register client socket to Poll instance: {:?}", e);
                    continue;
                }

                clients.insert(token, client);
            }
            // event for existing client
            else if clients.contains_key(&event.token())
                && !inactive_clients.contains(&event.token())
            {
                if event.is_readable() {
                    let mut message_buf: [u8; protocol::MAX_MSG_LENGTH] =
                        [0; protocol::MAX_MSG_LENGTH];

                    // read the incoming message and get the client address
                    // if event token doesn't match any client, skip and continue listening
                    let (read_result, client_address) = match clients.get_mut(&event.token()) {
                        Some(c) => (c.socket().read(&mut message_buf), c.address()),
                        None => {
                            warn!("no client for this event token");
                            continue;
                        }
                    };

                    match read_result {
                        Ok(0) => {
                            // client disconnected
                            inactive_clients.insert(event.token());
                            continue;
                        }
                        Ok(n) => {
                            let mut byte_sequences: Vec<Vec<u8>> = Vec::new();
                            // add read bytes to client's pending buffer
                            if let Some(c) = clients.get_mut(&event.token()) {
                                c.add_read_bytes(&mut message_buf[..n].to_vec());

                                // if this client's pending buffer doesn't have enough bytes for full header, continue to the next event
                                while c.pending_buffer().len() >= 12 {
                                    let msg_length = u32::from_be_bytes(
                                        c.pending_buffer()[0..4].try_into().unwrap(),
                                    ) as usize;
                                    debug!(message_length = msg_length);
                                    if msg_length > c.pending_buffer().len() || msg_length < 12 {
                                        debug!(
                                            header_msg_length = msg_length,
                                            buffer_length = c.pending_buffer().len(),
                                            "message length from header and pending buffer length don't match"
                                        );
                                        break;
                                    }
                                    byte_sequences.push(c.remove_parsed_bytes(msg_length));
                                    debug!(
                                        pending_buffer = format!("{:?}", c.pending_buffer()),
                                        "after removing parsed bytes"
                                    );
                                }
                            }

                            for sequence in byte_sequences {
                                if inactive_clients.contains(&event.token()) {
                                    break;
                                }
                                // parse incoming message. if any error, send an ERR message back to client
                                let parsed_msg = match protocol::parse_message(sequence) {
                                    Ok(m) => Some(m),
                                    Err(e) => {
                                        warn!(
                                            "failed to parse message -- sending ERR message to client; error: {:?}",
                                            e.err
                                        );
                                        if let Some(c) = clients.get_mut(&event.token()) {
                                            if let Err(e) = protocol::send_err_message(
                                                c,
                                                e.request_msg_id,
                                                e.err,
                                            ) {
                                                warn!(
                                                    "failed to send error message to client: {:?}",
                                                    e
                                                );
                                            }
                                        }
                                        None
                                    }
                                };

                                // if there is an error parsing message from client, disconnect
                                if parsed_msg.is_none() {
                                    inactive_clients.insert(event.token());
                                    continue;
                                }

                                // if request message is read successfully, continue to process the message
                                let parsed_msg_struct = parsed_msg.unwrap();

                                info!(
                                    client = client_address.to_string(),
                                    msg_id = parsed_msg_struct.id,
                                    msg_length = parsed_msg_struct.length,
                                    msg_type = parsed_msg_struct.message_type,
                                    "received message",
                                );

                                match parsed_msg_struct.message_type.as_str() {
                                    "TST" => {
                                        // echo TST message
                                        if let Some(c) = clients.get_mut(&event.token()) {
                                            if let Err(e) =
                                                protocol::write_message(c, parsed_msg_struct)
                                            {
                                                warn!("failed to echo TST message: {:?}", e);
                                                inactive_clients.insert(event.token());
                                            }
                                        }
                                    } // TST type
                                    "USR" => {
                                        // check if username in request USR message is available
                                        let username_taken = clients.values().any(|c| {
                                            c.username().as_deref()
                                                == Some(parsed_msg_struct.payload.as_str())
                                        });
                                        if let Some(c) = clients.get_mut(&event.token()) {
                                            if username_taken
                                                || parsed_msg_struct.payload.len() == 0
                                            {
                                                // if username is already attached to an existing client, send an ERR message to client
                                                if let Err(e) = protocol::send_err_message(
                                                    c,
                                                    Some(parsed_msg_struct.id),
                                                    String::from(
                                                        "username already taken or missing username payload",
                                                    ),
                                                ) {
                                                    warn!(
                                                        "failed to send error message to client: {:?}",
                                                        e
                                                    );
                                                    inactive_clients.insert(event.token());
                                                }
                                            } else {
                                                // if username is available, register the username
                                                c.register_user(
                                                    parsed_msg_struct.payload.clone(),
                                                    String::from("general"),
                                                );

                                                // echo the message back to client
                                                if let Err(e) =
                                                    protocol::write_message(c, parsed_msg_struct)
                                                {
                                                    warn!("failed to echo USR message: {:?}", e);
                                                    inactive_clients.insert(event.token());
                                                }
                                            }
                                        }
                                    } // USR type
                                    "MSG" => {
                                        // extract channel and content from payload
                                        let parts: Vec<&str> =
                                            parsed_msg_struct.payload.splitn(2, ' ').collect();
                                        if parts.len() < 2 {
                                            if let Some(c) = clients.get_mut(&event.token()) {
                                                if let Err(e) = protocol::send_err_message(
                                                    c,
                                                    Some(parsed_msg_struct.id),
                                                    String::from(
                                                        "missing information in payload -- payload format should be <channel_name> <chat_content>",
                                                    ),
                                                ) {
                                                    warn!(
                                                        "failed to send error message to client: {:?}",
                                                        e
                                                    );
                                                    inactive_clients.insert(event.token());
                                                }
                                            }
                                            continue;
                                        }

                                        let channel = parts[0];
                                        let content = parts[1];

                                        let mut sender = String::new();
                                        if let Some(c) = clients.get_mut(&event.token()) {
                                            if let Some(u) = c.username()
                                                && available_channels.contains(&channel)
                                            {
                                                sender = u;
                                            } else {
                                                // if sender's username is not available, send ERR message
                                                warn!(
                                                    "there is no username registered for this client or invalid channel"
                                                );
                                                if let Err(e) = protocol::send_err_message(
                                                    c,
                                                    Some(parsed_msg_struct.id),
                                                    String::from(
                                                        "no user registered for this client or invalid channel",
                                                    ),
                                                ) {
                                                    warn!(
                                                        "failed to send error message to client: {:?}",
                                                        e
                                                    );
                                                    inactive_clients.insert(event.token());
                                                }
                                                continue;
                                            }
                                        };

                                        // get a list of clients with non-empty username and belong to the request message's channel
                                        let channel_users = clients.iter_mut().filter(|(_, c)| {
                                            c.username().is_some()
                                                && c.channels().contains(&channel.to_string())
                                        });

                                        debug!(
                                            users = format!("{:?}", channel_users),
                                            "broadcasting message to users"
                                        );

                                        // broadcast request chat message to all users in the channel
                                        for (recipient_token, recipient_client) in channel_users {
                                            let mut msg_id = None;
                                            // if this client is the message sender, use the same message id as the request message
                                            if recipient_client.username().unwrap() == sender {
                                                msg_id = Some(parsed_msg_struct.id);
                                            }

                                            match protocol::build_message(
                                                "MSG",
                                                msg_id,
                                                format!("{} {} {}", sender, channel, content),
                                            ) {
                                                Ok(m) => {
                                                    if let Err(e) =
                                                        protocol::write_message(recipient_client, m)
                                                    {
                                                        warn!(
                                                            "failed to write MSG message: {:?}",
                                                            e
                                                        );
                                                        inactive_clients.insert(*recipient_token);
                                                    }
                                                }
                                                Err(e) => {
                                                    warn!("cannot build MSG message: {}", e);
                                                    inactive_clients.insert(*recipient_token);
                                                }
                                            };
                                        }
                                    } // MSG type
                                    _ => {
                                        warn!("invalid message type");
                                        inactive_clients.insert(event.token());
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            warn!(
                                "Error reading from client {}: {}",
                                client_address.to_string(),
                                e
                            );
                            inactive_clients.insert(event.token());
                        }
                    }
                }
            }
        }

        for token in inactive_clients {
            if let Some(mut c) = clients.remove(&token) {
                tokenmanager.free_token(token);
                if let Err(e) = poll.registry().deregister(c.socket()) {
                    warn!("failed to deregister client socket: {:?}", e);
                }
                info!("Disconnected from {}", c.address());
            }
        }
    }
}
