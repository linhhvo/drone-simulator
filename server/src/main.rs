use std::{
    collections::HashMap,
    env,
    io::{self, Read},
};

use mio::net::TcpListener;
use mio::{Events, Interest, Poll, Token};

use server::client::Client;
use server::protocol;
use server::tokenmanager::TokenManager;

fn main() -> io::Result<()> {
    let args: Vec<String> = env::args().collect();
    if args.len() != 2 {
        eprintln!("Invalid command arguments. Requires argument: <port>");
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid command",
        ));
    }

    let address = format!("0.0.0.0:{}", &args[1])
        .parse()
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;

    let mut server = TcpListener::bind(address)?;

    let mut tokenmanager = TokenManager::new();
    let mut poll = Poll::new()?;
    let mut events = Events::with_capacity(128);

    let listen_token = tokenmanager.allocate_token();
    poll.registry()
        .register(&mut server, listen_token, Interest::READABLE)?;

    let mut clients: HashMap<Token, Client> = HashMap::new();

    loop {
        poll.poll(&mut events, None)?;

        for event in events.iter() {
            // new client connection
            if event.token() == listen_token {
                let (socket, address) = match server.accept() {
                    Ok((s, a)) => (s, a),
                    Err(e) if e.kind() == io::ErrorKind::ConnectionAborted => {
                        eprintln!("client aborted connection: {e}");
                        continue;
                    }
                    Err(e) => return Err(e),
                };
                println!("\nAccepting connection from {}", address.to_string());

                // generate token to attach to client
                let mut client = Client::new(socket, address);
                let token = tokenmanager.allocate_token();

                poll.registry().register(
                    client.socket(),
                    token,
                    Interest::READABLE | Interest::WRITABLE,
                )?;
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
                            eprintln!("Token is not associated with an existing client.");
                            continue;
                        }
                    };

                    match read_result {
                        Ok(0) => {
                            println!("Client {} disconnected.", client_address.to_string());
                            tokenmanager.free_token(event.token());
                            if let Some(mut c) = clients.remove(&event.token()) {
                                poll.registry().deregister(c.socket())?;
                            }
                        }
                        Ok(n) => {
                            // read incoming message. if any error, send an ERR message back to client
                            let read_msg = match protocol::read_message(n, message_buf) {
                                Ok(m) => Some(m),
                                Err(e) => {
                                    match protocol::build_message("ERR", e.request_msg_id, e.err) {
                                        Ok(m) => {
                                            if let Some(c) = clients.get_mut(&event.token()) {
                                                if let Err(e) = protocol::write_message(c, m) {
                                                    eprintln!("{e}");
                                                }
                                            }
                                        }
                                        Err(e) => {
                                            eprintln!("cannot build error message: {}", e);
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
                                    println!("Disconnected from {}", c.address());
                                }
                                continue;
                            }

                            // if request message is read successfully, continue to process the message
                            let formatted_read_msg = read_msg.unwrap();
                            let mut close_connection = false;

                            println!(
                                "{} message received from client {}: length = {}; id = {}; payload = {}",
                                formatted_read_msg.message_type,
                                client_address.to_string(),
                                formatted_read_msg.length,
                                formatted_read_msg.id,
                                formatted_read_msg.payload,
                            );

                            match formatted_read_msg.message_type.as_str() {
                                "TST" => {
                                    // echo TST message
                                    if let Some(c) = clients.get_mut(&event.token()) {
                                        if let Err(e) =
                                            protocol::write_message(c, formatted_read_msg)
                                        {
                                            eprintln!("{e}");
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
                                        match protocol::build_message(
                                            "ERR",
                                            Some(formatted_read_msg.id),
                                            String::from("username already taken!"),
                                        ) {
                                            Ok(m) => {
                                                if let Some(c) = clients.get_mut(&event.token()) {
                                                    if let Err(e) = protocol::write_message(c, m) {
                                                        eprintln!("{e}");
                                                        close_connection = true;
                                                    }
                                                }
                                            }
                                            Err(e) => {
                                                eprintln!("cannot build error message: {}", e);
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
                                                eprintln!("{e}");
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
                                    }

                                    // if sender's username is not available, disconnect
                                    if username.is_none() {
                                        eprintln!(
                                            "there is no username registered for this client"
                                        );
                                        tokenmanager.free_token(event.token());
                                        if let Some(mut c) = clients.remove(&event.token()) {
                                            poll.registry().deregister(c.socket())?;
                                            println!("Disconnected from {}", c.address());
                                        }
                                        continue;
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
                                                    eprintln!("{e}");
                                                    close_connection = true;
                                                }
                                            }
                                            Err(e) => {
                                                eprintln!("cannot build MSG message: {}", e);
                                                close_connection = true;
                                            }
                                        }
                                    }
                                }
                                _ => {
                                    eprintln!("invalid message type");
                                    close_connection = true;
                                }
                            }

                            if close_connection {
                                tokenmanager.free_token(event.token());
                                if let Some(mut c) = clients.remove(&event.token()) {
                                    poll.registry().deregister(c.socket())?;
                                    println!("Disconnected from {}", c.address());
                                }
                                continue;
                            }
                        }
                        Err(e) => {
                            eprintln!(
                                "Error reading from client {}: {}",
                                client_address.to_string(),
                                e
                            );
                            tokenmanager.free_token(event.token());
                            if let Some(mut c) = clients.remove(&event.token()) {
                                poll.registry().deregister(c.socket())?;
                                println!("Disconnected from {}", c.address());
                            }
                        }
                    }
                }
            }
        }
    }
}
