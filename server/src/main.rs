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
    let message_types: Vec<&[u8]> = ["TST", "USR", "MSG"].map(|s| s.as_bytes()).to_vec();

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

    // let avai_channels: Vec<String> = ["general"].map(String::from).to_vec();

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
                    let mut message_buf: [u8; 160] = [0; 160];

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
                            clients.remove(&event.token());
                        }
                        Ok(n) => {
                            // read incoming message. if any error, send an ERR message back to client
                            let read_msg = match protocol::read_message(n, message_buf) {
                                Ok(m) => Some(m),
                                Err(e) => {
                                    match protocol::build_message("ERR", e.request_msg_id, e.err) {
                                        Ok(m) => {
                                            if let Err(e) = protocol::write_message(
                                                &mut clients,
                                                event.token(),
                                                m,
                                            ) {
                                                eprintln!("{e}");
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
                                // echo TST message
                                "TST" => {
                                    if let Err(e) = protocol::write_message(
                                        &mut clients,
                                        event.token(),
                                        formatted_read_msg,
                                    ) {
                                        eprintln!("{e}");
                                        close_connection = true;
                                    }
                                }
                                // check if username in request USR message is available
                                // if not, send an ERR message to client
                                // else register the username
                                "USR" => {
                                    if let Some(_) = clients.iter().find(|(_, c)| {
                                        c.username().clone().unwrap_or_else(|| String::from(""))
                                            == formatted_read_msg.payload
                                    }) {
                                        match protocol::build_message(
                                            "ERR",
                                            Some(formatted_read_msg.id),
                                            String::from("username already taken!"),
                                        ) {
                                            Ok(m) => {
                                                if let Err(e) = protocol::write_message(
                                                    &mut clients,
                                                    event.token(),
                                                    m,
                                                ) {
                                                    eprintln!("{e}");
                                                    close_connection = true;
                                                }
                                            }
                                            Err(e) => {
                                                eprintln!("cannot build error message: {}", e);
                                                close_connection = true;
                                            }
                                        }
                                    } else {
                                        if let Some(c) = clients.get_mut(&event.token()) {
                                            c.register_user(
                                                formatted_read_msg.payload,
                                                String::from("general"),
                                            );
                                        }
                                    }
                                }
                                // "MSG" => print!(),
                                _ => {
                                    eprint!("invalid message type");
                                    close_connection = true;
                                }
                            }

                            if close_connection {
                                tokenmanager.free_token(event.token());
                                if let Some(mut c) = clients.remove(&event.token()) {
                                    poll.registry().deregister(c.socket())?;
                                }
                                continue;
                            }

                            //                             if message_type == "MSG" {
                            //                                 println!("MSG payload: {payload}");
                            //
                            //                                 let mut content = payload;
                            //                                 let mut channel = "general";
                            //                                 let parts: Vec<&str> = payload.splitn(2, ' ').collect();
                            //                                 if parts.len() > 1 {
                            //                                     channel = parts[0];
                            //                                     content = parts[1];
                            //                                 }
                            //
                            //                                 if let Some(sender) = &username {
                            //                                     if avai_channels.contains(&channel.to_string()) {
                            //                                         if let Some(user_list) = channels.get(&channel.to_string())
                            //                                         {
                            //                                             for u in user_list {
                            //                                                 if let Some(t) = users.get(u) {
                            //                                                     if let Some(c) = clients.get_mut(t) {
                            //                                                         let mut msg_id = stdrandom::random_u32();
                            //                                                         if u == sender {
                            //                                                             msg_id = id;
                            //                                                         }
                            //                                                         let msg_message = build_message(
                            //                                                             "MSG ".to_string(),
                            //                                                             msg_id,
                            //                                                             format!("{sender} {channel} {content}"),
                            //                                                         );
                            //                                                         println!(
                            //                                                             "sending message to {u} at {}",
                            //                                                             c.address
                            //                                                         );
                            //
                            //                                                         if let Err(e) =
                            //                                                             c.socket.write_all(&msg_message)
                            //                                                         {
                            //                                                             eprintln!(
                            //                                                                 "Error writing to client {}: {}",
                            //                                                                 client_address.to_string(),
                            //                                                                 e
                            //                                                             );
                            //                                                         }
                            //                                                     }
                            //                                                 }
                            //                                             }
                            //                                             continue;
                            //                                         }
                            //                                     }
                            //                                 }
                            //                             }
                        }
                        Err(e) => {
                            eprintln!(
                                "Error reading from client {}: {}",
                                client_address.to_string(),
                                e
                            );
                            tokenmanager.free_token(event.token());
                            clients.remove(&event.token());
                        }
                    }
                }
            }
        }
    }
}
