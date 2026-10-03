use std::{
    collections::HashMap,
    env,
    io::{self, Read},
};

use mio::net::TcpListener;
use mio::{Events, Interest, Poll, Token};

use tracing::{error, info, warn};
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

    loop {
        if let Err(e) = poll.poll(&mut events, None) {
            error!("failed to poll: {:?}", e);
            info!("shutting down...");
            return Err(e);
        }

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
            else if clients.contains_key(&event.token()) {
                if event.is_readable() {
                    let mut message_buf: [u8; protocol::MAX_MSG_LENGTH] =
                        [0; protocol::MAX_MSG_LENGTH];

                    // read the incoming message and get the client address and username
                    // if event token doesn't match any client, skip and continue listening
                    let (read_result, client_address, username) = {
                        if let Some(c) = clients.get_mut(&event.token()) {
                            (c.socket().read(&mut message_buf), c.address(), c.username())
                        } else {
                            warn!("Token is not associated with an existing client.");
                            continue;
                        }
                    };

                    match read_result {
                        Ok(0) => {
                            tokenmanager.free_token(event.token());
                            if let Some(mut c) = clients.remove(&event.token()) {
                                if let Err(e) = poll.registry().deregister(c.socket()) {
                                    warn!("failed to deregister client socket: {:?}", e);
                                    continue;
                                }
                            }
                            info!("Client {} disconnected.", client_address.to_string());
                        }
                        Ok(n) => {
                            // read incoming message. if any error, send an ERR message back to client
                            let read_msg = match protocol::read_message(
                                n,
                                message_buf[0..n].to_vec(),
                            ) {
                                Ok(m) => Some(m),
                                Err(e) => {
                                    warn!(
                                        "failed to read message -- sending ERR message to client; error: {:?}",
                                        e.err
                                    );
                                    if let Some(c) = clients.get_mut(&event.token()) {
                                        if let Err(e) =
                                            protocol::send_err_message(c, e.request_msg_id, e.err)
                                        {
                                            warn!(
                                                "failed to send error message to client: {:?}",
                                                e
                                            );
                                        }
                                    }
                                    None
                                }
                            };

                            // if there is an error reading message from client, disconnect
                            if read_msg.is_none() {
                                tokenmanager.free_token(event.token());
                                if let Some(mut c) = clients.remove(&event.token()) {
                                    poll.registry().deregister(c.socket())?;
                                    info!("Disconnected from {}", c.address());
                                }
                                continue;
                            }

                            // if request message is read successfully, continue to process the message
                            let formatted_read_msg = read_msg.unwrap();
                            let mut close_connection = false;

                            info!(
                                client = client_address.to_string(),
                                msg_id = formatted_read_msg.id,
                                msg_length = formatted_read_msg.length,
                                msg_type = formatted_read_msg.message_type,
                                "received message",
                            );

                            match formatted_read_msg.message_type.as_str() {
                                "TST" => {
                                    // echo TST message
                                    if let Some(c) = clients.get_mut(&event.token()) {
                                        if let Err(e) =
                                            protocol::write_message(c, formatted_read_msg)
                                        {
                                            warn!("failed to echo TST message: {:?}", e);
                                            close_connection = true;
                                        }
                                    }
                                }
                                "USR" => {
                                    // check if username in request USR message is available
                                    if let Some(_) = clients.iter().find(|(_, c)| {
                                        c.username().clone().unwrap_or_else(|| String::from(""))
                                            == formatted_read_msg.payload
                                    }) {
                                        // if username is already attached to an existing client, send an ERR message to client
                                        if let Some(c) = clients.get_mut(&event.token()) {
                                            if let Err(e) = protocol::send_err_message(
                                                c,
                                                Some(formatted_read_msg.id),
                                                String::from("username already taken!"),
                                            ) {
                                                warn!(
                                                    "failed to send error message to client: {:?}",
                                                    e
                                                );
                                                close_connection = true;
                                            }
                                        }
                                    } else {
                                        // if username is available, register the username
                                        if let Some(c) = clients.get_mut(&event.token()) {
                                            c.register_user(
                                                formatted_read_msg.payload.clone(),
                                                String::from("general"),
                                            );
                                        }

                                        // echo the message back to client
                                        if let Some(c) = clients.get_mut(&event.token()) {
                                            if let Err(e) =
                                                protocol::write_message(c, formatted_read_msg)
                                            {
                                                warn!("failed to echo USR message: {:?}", e);
                                                close_connection = true;
                                            }
                                        }
                                    }
                                }
                                "MSG" => {
                                    // extract channel and content from payload
                                    let mut content = formatted_read_msg.payload.as_ref();
                                    let mut channel = "general";
                                    let parts: Vec<&str> =
                                        formatted_read_msg.payload.splitn(2, ' ').collect();
                                    if parts.len() > 1 {
                                        channel = parts[0];
                                        content = parts[1];
                                    } else {
                                        if let Some(c) = clients.get_mut(&event.token()) {
                                            if let Err(e) = protocol::send_err_message(
                                                c,
                                                Some(formatted_read_msg.id),
                                                String::from(
                                                    "missing information in payload -- payload format should be <channel_name> <chat_content>",
                                                ),
                                            ) {
                                                warn!(
                                                    "failed to send error message to client: {:?}",
                                                    e
                                                );
                                                close_connection = true;
                                            }
                                        }
                                    }

                                    // if sender's username is not available, disconnect
                                    if username.is_none() {
                                        warn!("there is no username registered for this client");
                                        if let Some(c) = clients.get_mut(&event.token()) {
                                            if let Err(e) = protocol::send_err_message(
                                                c,
                                                Some(formatted_read_msg.id),
                                                String::from("no user registered for this client"),
                                            ) {
                                                warn!(
                                                    "failed to send error message to client: {:?}",
                                                    e
                                                );
                                                close_connection = true;
                                            }
                                        }
                                    }

                                    let sender = username.unwrap();

                                    // get a list of clients with non-empty username and belong to the request message's channel
                                    let channel_users: Vec<&mut Client> = clients
                                        .values_mut()
                                        .filter(|c| {
                                            c.username().is_some()
                                                && c.channels().contains(&channel.to_string())
                                        })
                                        .collect();

                                    // broadcast request chat message to all users in the channel
                                    for client in channel_users {
                                        let mut msg_id = None;
                                        // if this client is the message sender, use the same message id as the request message
                                        if client.username().unwrap() == sender {
                                            msg_id = Some(formatted_read_msg.id);
                                        }

                                        match protocol::build_message(
                                            "MSG",
                                            msg_id,
                                            format!("{sender} {channel} {content}"),
                                        ) {
                                            Ok(m) => {
                                                if let Err(e) = protocol::write_message(client, m) {
                                                    warn!("failed to write MSG message: {:?}", e);
                                                    close_connection = true;
                                                }
                                            }
                                            Err(e) => {
                                                warn!("cannot build MSG message: {}", e);
                                                close_connection = true;
                                            }
                                        }
                                    }
                                }
                                _ => {
                                    warn!("invalid message type");
                                    close_connection = true;
                                }
                            }

                            if close_connection {
                                tokenmanager.free_token(event.token());
                                if let Some(mut c) = clients.remove(&event.token()) {
                                    poll.registry().deregister(c.socket())?;
                                    info!("Disconnected from {}", c.address());
                                }
                                continue;
                            }
                        }
                        Err(e) => {
                            warn!(
                                "Error reading from client {}: {}",
                                client_address.to_string(),
                                e
                            );
                            tokenmanager.free_token(event.token());
                            if let Some(mut c) = clients.remove(&event.token()) {
                                poll.registry().deregister(c.socket())?;
                                info!("Disconnected from {}", c.address());
                            }
                        }
                    }
                }
            }
        }
    }
}
