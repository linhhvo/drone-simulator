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

fn build_error_message() -> Vec<u8> {
    let payload = String::from("user already exists");
    let length = 12 + payload.len();
    let id = stdrandom::random_u32();
    let msg_type = String::from("ERR ");

    let mut message: Vec<u8> = Vec::new();

    message.extend(&(length as u32).to_be_bytes());
    message.extend(&id.to_be_bytes());
    message.extend(msg_type.as_bytes());
    message.extend(payload.as_bytes());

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
            else if let Some(c) = clients.get_mut(&event.token()) {
                if event.is_readable() {
                    let mut message_buf: [u8; 160] = [0; 160];

                    match c.socket.read(&mut message_buf) {
                        Ok(0) => {
                            println!("Client {} disconnected.", c.address.to_string());
                            tokenmanager.free_token(event.token());
                            clients.remove(&event.token());
                            if let Some(username) = &users
                                .iter()
                                .find(|(_, token)| token == &&event.token())
                                .map(|(key, _)| key)
                                .cloned()
                            {
                                users.remove(username);
                            }
                        }
                        Ok(n) if n < 12 => {
                            eprint!("Invalid message length");
                            continue;
                        }
                        Ok(n) => {
                            // extract the message components only for valid message types
                            if message_types.contains(&&message_buf[8..11]) == true {
                                // if &message_buf[8..12] == "TST ".as_bytes() {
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
                                        let error_message: Vec<u8> = build_error_message();
                                        eprintln!("user {payload} already exists");
                                        if let Err(e) = c.socket.write_all(&error_message) {
                                            eprintln!(
                                                "Error writing to client {}: {}",
                                                c.address.to_string(),
                                                e
                                            );
                                        };
                                        continue;
                                    } else {
                                        users.insert(payload.to_string(), event.token());
                                    }
                                }

                                println!(
                                    "{message_type} message received from client {}: length = {length}; id = {id}; type = {message_type}; payload = {payload}",
                                    c.address.to_string()
                                );

                                // echo the message back to client
                                if let Err(e) = c.socket.write_all(&message_buf[..n]) {
                                    eprintln!(
                                        "Error writing to client {}: {}",
                                        c.address.to_string(),
                                        e
                                    );
                                    tokenmanager.free_token(event.token());
                                    clients.remove(&event.token());
                                }
                            } else {
                                println!("Received a invalid message type.");
                                c.socket.write(&[])?;
                            }
                        }
                        Err(e) => {
                            eprintln!("Error reading from client {}: {}", c.address.to_string(), e);
                            tokenmanager.free_token(event.token());
                            clients.remove(&event.token());
                        }
                    }
                }
            }
        }
    }
}
