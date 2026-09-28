mod tokenmanager;

use std::{
    collections::HashMap,
    env,
    io::{self, Read, Write},
    net::SocketAddr,
};

use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Token};

use crate::tokenmanager::TokenManager;

struct Client {
    socket: TcpStream,
    address: SocketAddr,
}

fn build_message(msg_type: String, msg_id: u32, msg_payload: String) -> Vec<u8> {
    let length = 12 + msg_payload.len();
    let mut message: Vec<u8> = Vec::new();

    message.extend(&(length as u32).to_be_bytes());
    message.extend(msg_id.to_be_bytes());
    message.extend(msg_type.as_bytes());
    message.extend(msg_payload.as_bytes());

    return message;
}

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
    let mut users: HashMap<String, Token> = HashMap::new();
    let mut channels: HashMap<String, Vec<String>> = HashMap::new();

    let avai_channels: Vec<String> = ["general"].map(String::from).to_vec();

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
                let mut client = Client { socket, address };
                let token = tokenmanager.allocate_token();

                poll.registry().register(
                    &mut client.socket,
                    token,
                    Interest::READABLE | Interest::WRITABLE,
                )?;
                clients.insert(token, client);
            }
            // event for existing client
            else if clients.contains_key(&event.token()) {
                if event.is_readable() {
                    let mut message_buf: [u8; 160] = [0; 160];

                    let (read_result, client_address) = {
                        let c = clients.get_mut(&event.token()).unwrap();
                        (c.socket.read(&mut message_buf), c.address)
                    };

                    let username = users
                        .iter()
                        .find(|(_, token)| token == &&event.token())
                        .map(|(key, _)| key.clone());

                    match read_result {
                        Ok(0) => {
                            println!("Client {} disconnected.", client_address.to_string());
                            tokenmanager.free_token(event.token());
                            clients.remove(&event.token());
                            if let Some(u) = username {
                                users.remove(&u);
                                if let Some(l) = channels.get_mut("general") {
                                    let i = l.iter().position(|username| username == &u).unwrap();
                                    l.remove(i);
                                }
                            }
                        }
                        Ok(n) if n < 12 => {
                            eprint!("Invalid message length");
                            continue;
                        }
                        Ok(n) => {
                            // extract the message components only for valid message types
                            if message_types.contains(&&message_buf[8..11]) == true {
                                let length =
                                    u32::from_be_bytes(message_buf[0..4].try_into().unwrap());
                                let id = u32::from_be_bytes(message_buf[4..8].try_into().unwrap());
                                let message_type =
                                    str::from_utf8(message_buf[8..11].try_into().unwrap()).unwrap();
                                let payload =
                                    str::from_utf8(message_buf[12..n].try_into().unwrap())
                                        .unwrap()
                                        .trim();

                                if message_type == "USR" {
                                    if users.contains_key(&payload.to_string()) {
                                        // write ERR message when user already exists
                                        let error_message: Vec<u8> = build_message(
                                            "ERR ".to_string(),
                                            id,
                                            String::from("Username already taken!"),
                                        );
                                        eprintln!("username {payload} already taken");

                                        if let Some(c) = clients.get_mut(&event.token()) {
                                            if let Err(e) = c.socket.write_all(&error_message) {
                                                eprintln!(
                                                    "Error writing to client {}: {}",
                                                    c.address.to_string(),
                                                    e
                                                );
                                            };
                                        }
                                        continue;
                                    } else {
                                        users.insert(payload.to_string(), event.token());
                                        if let Some(user_list) = channels.get_mut("general") {
                                            user_list.insert(user_list.len(), payload.to_string());
                                        } else {
                                            channels.insert(
                                                "general".to_string(),
                                                vec![payload.to_string()],
                                            );
                                        };
                                        println!("channel and users list: {:?}", channels);
                                    }
                                }

                                if message_type == "MSG" {
                                    println!("MSG payload: {payload}");

                                    let mut content = payload;
                                    let mut channel = "general";
                                    let parts: Vec<&str> = payload.splitn(2, ' ').collect();
                                    if parts.len() > 1 {
                                        channel = parts[0];
                                        content = parts[1];
                                    }

                                    if let Some(sender) = &username {
                                        if avai_channels.contains(&channel.to_string()) {
                                            if let Some(user_list) =
                                                channels.get(&channel.to_string())
                                            {
                                                for u in user_list {
                                                    if let Some(t) = users.get(u) {
                                                        if let Some(c) = clients.get_mut(t) {
                                                            let mut msg_id =
                                                                stdrandom::random_u32();
                                                            if u == sender {
                                                                msg_id = id;
                                                            }
                                                            let msg_message = build_message(
                                                                "MSG ".to_string(),
                                                                msg_id,
                                                                format!(
                                                                    "{sender} {channel} {content}"
                                                                ),
                                                            );
                                                            println!(
                                                                "sending message to {u} at {}",
                                                                c.address
                                                            );

                                                            if let Err(e) =
                                                                c.socket.write_all(&msg_message)
                                                            {
                                                                eprintln!(
                                                                    "Error writing to client {}: {}",
                                                                    client_address.to_string(),
                                                                    e
                                                                );
                                                            }
                                                        }
                                                    }
                                                }
                                                continue;
                                            }
                                        }
                                    }
                                }

                                println!(
                                    "{message_type} message received from client {}: length = {length}; id = {id}; type = {message_type}; payload = {payload}",
                                    client_address.to_string()
                                );

                                // echo the message back to client
                                if let Some(c) = clients.get_mut(&event.token()) {
                                    if let Err(e) = c.socket.write_all(&message_buf[..n]) {
                                        eprintln!(
                                            "Error writing to client {}: {}",
                                            client_address.to_string(),
                                            e
                                        );
                                        tokenmanager.free_token(event.token());
                                        clients.remove(&event.token());
                                    }
                                }
                            } else {
                                println!("Received an invalid message type.");
                                if let Some(c) = clients.get_mut(&event.token()) {
                                    c.socket.write(&[])?;
                                }
                            }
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
