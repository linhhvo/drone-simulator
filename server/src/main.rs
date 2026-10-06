use std::{
    collections::{HashMap, HashSet},
    env,
    io::{self, IsTerminal, Read},
};

use mio::net::TcpListener;
use mio::{Events, Interest, Poll, Token};

use tracing::{debug, error, info, warn};
use tracing_subscriber::EnvFilter;

use server::protocol;
use server::tokenmanager::TokenManager;
use server::{client::Client, metric::Metric};

fn main() -> io::Result<()> {
    // set up tracing for logging
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .init();

    let mut metrics = Metric::new();

    let args: Vec<String> = env::args().collect();
    if args.len() != 2 {
        error!("Invalid command arguments. Requires argument: <port>");
        info!("shutting down...");
        metrics.add_error_event();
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
            metrics.add_error_event();
            return Err(io::Error::new(io::ErrorKind::InvalidInput, e));
        }
    };

    let mut server = match TcpListener::bind(address) {
        Ok(s) => s,
        Err(e) => {
            error!("failed to bind to address {address}");
            info!("shutting down...");
            metrics.add_error_event();
            return Err(e);
        }
    };

    let mut tokenmanager = TokenManager::new();

    let mut poll = match Poll::new() {
        Ok(poll) => poll,
        Err(e) => {
            error!("failed to create Poll instance: {:?}", e);
            info!("shutting down...");
            metrics.add_error_event();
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
        metrics.add_error_event();
        return Err(e);
    }

    let mut clients: HashMap<Token, Client> = HashMap::new();
    let available_channels = vec!["general"];

    loop {
        if let Err(e) = poll.poll(&mut events, None) {
            error!("failed to poll: {:?}", e);
            info!("shutting down...");
            metrics.add_error_event();
            return Err(e);
        }

        let mut inactive_clients: HashSet<Token> = HashSet::new();

        'events: for event in events.iter() {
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
                        metrics.add_error_event();
                        return Err(e);
                    }
                };

                metrics.add_connection();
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
                    metrics.add_error_event();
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

                    loop {
                        let Some(c) = clients.get_mut(&event.token()) else {
                            break;
                        };
                        match c.socket().read(&mut message_buf) {
                            Ok(0) => {
                                // client disconnected
                                inactive_clients.insert(event.token());
                                continue 'events;
                            }
                            Ok(n) => c.add_read_bytes(&mut message_buf[..n].to_vec()), // add read bytes to client's pending buffer
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break, // no more data to read, wait for the next event
                            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue, // retry
                            Err(e) => {
                                warn!("Error reading from client {}: {}", c.address(), e);
                                inactive_clients.insert(event.token());
                                metrics.add_error_event();
                                break;
                            }
                        }
                    }
                    // read the incoming message and get the client address
                    // if event token doesn't match any client, skip and continue listening
                    let client_address = match clients.get_mut(&event.token()) {
                        Some(c) => c.address(),
                        None => {
                            warn!("no client for this event token");
                            metrics.add_error_event();
                            continue;
                        }
                    };

                    let mut complete_messages: Vec<Vec<u8>> = Vec::new();

                    if let Some(c) = clients.get_mut(&event.token()) {
                        // if this client's pending buffer doesn't have enough bytes for full header, continue to the next event
                        while c.pending_buffer().len() >= 12 {
                            let msg_length =
                                u32::from_be_bytes(c.pending_buffer()[0..4].try_into().unwrap())
                                    as usize;
                            debug!(msg_length);
                            if msg_length < 12 || msg_length > protocol::MAX_MSG_LENGTH {
                                warn!(msg_length, "invalid message length");
                                metrics.add_error_event();
                                if let Err(e) = protocol::send_err_message(
                                    c,
                                    None,
                                    String::from("invalid message length"),
                                ) {
                                    metrics.add_error_event();
                                    warn!("failed to send error message to client: {:?}", e);
                                }
                                inactive_clients.insert(event.token());
                                break;
                            }

                            // partial message, need more bytes
                            if msg_length > c.pending_buffer().len() {
                                break;
                            }

                            complete_messages.push(c.remove_parsed_bytes(msg_length));
                            metrics.add_message();
                            debug!(
                                pending_buffer = format!("{:?}", c.pending_buffer()),
                                "after removing parsed bytes"
                            );
                        }
                    }

                    for sequence in complete_messages {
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
                                metrics.add_error_event();
                                if let Some(c) = clients.get_mut(&event.token()) {
                                    if let Err(e) =
                                        protocol::send_err_message(c, e.request_msg_id, e.err)
                                    {
                                        warn!("failed to send error message to client: {:?}", e);
                                        metrics.add_error_event();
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
                                    if let Err(e) = protocol::write_message(c, parsed_msg_struct) {
                                        warn!("failed to echo TST message: {:?}", e);
                                        metrics.add_error_event();
                                        inactive_clients.insert(event.token());
                                    }
                                }
                            } // TST type
                            "MET" => {
                                if let Some(c) = clients.get_mut(&event.token()) {
                                    match protocol::build_message(
                                        "MET",
                                        Some(parsed_msg_struct.id),
                                        metrics.to_string()?,
                                    ) {
                                        Ok(m) => {
                                            if let Err(e) = protocol::write_message(c, m) {
                                                warn!("failed to write MET message: {:?}", e);
                                                metrics.add_error_event();
                                                inactive_clients.insert(event.token());
                                            }
                                        }
                                        Err(e) => {
                                            warn!("cannot build MET message: {}", e);
                                            metrics.add_error_event();
                                            inactive_clients.insert(event.token());
                                        }
                                    };
                                }
                            } // MET type
                            "USR" => {
                                // check if username in request USR message is available
                                let username_taken = clients.values().any(|c| {
                                    c.username().as_deref()
                                        == Some(parsed_msg_struct.payload.as_str())
                                });
                                if let Some(c) = clients.get_mut(&event.token()) {
                                    if username_taken || parsed_msg_struct.payload.len() == 0 {
                                        metrics.add_error_event();
                                        warn!("username already taken or missing username payload");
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
                                            metrics.add_error_event();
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
                                            metrics.add_error_event();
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
                                    metrics.add_error_event();
                                    warn!(
                                        "missing information in payload -- payload format should be <channel_name> <chat_content>"
                                    );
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
                                            metrics.add_error_event();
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
                                        warn!("no username registered or invalid channel");
                                        metrics.add_error_event();
                                        if let Err(e) = protocol::send_err_message(
                                            c,
                                            Some(parsed_msg_struct.id),
                                            String::from("no user registered or invalid channel"),
                                        ) {
                                            warn!(
                                                "failed to send error message to client: {:?}",
                                                e
                                            );
                                            metrics.add_error_event();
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

                                // broadcast request chat message to all users in the channel
                                for (recipient_token, recipient_client) in channel_users {
                                    match protocol::build_message(
                                        "MSG",
                                        Some(recipient_client.msg_id()),
                                        format!("{} {} {}", sender, channel, content),
                                    ) {
                                        Ok(m) => {
                                            if let Err(e) =
                                                protocol::write_message(recipient_client, m)
                                            {
                                                warn!("failed to write MSG message: {:?}", e);
                                                metrics.add_error_event();
                                                inactive_clients.insert(*recipient_token);
                                                continue;
                                            }
                                            recipient_client.increment_msg_id();
                                        }
                                        Err(e) => {
                                            warn!("cannot build MSG message: {}", e);
                                            metrics.add_error_event();
                                            inactive_clients.insert(*recipient_token);
                                        }
                                    };
                                }
                            } // MSG type
                            _ => {
                                warn!("invalid message type");
                                metrics.add_error_event();
                                inactive_clients.insert(event.token());
                            }
                        }
                    }
                }
            }
        }

        for token in inactive_clients {
            if let Some(mut c) = clients.remove(&token) {
                tokenmanager.free_token(token);
                if let Err(e) = poll.registry().deregister(c.socket()) {
                    metrics.add_error_event();
                    warn!("failed to deregister client socket: {:?}", e);
                }
                info!("Disconnected from {}", c.address());
            }
        }
    }
}
