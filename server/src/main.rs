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

fn main() -> io::Result<()> {
    let args: Vec<String> = env::args().collect();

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
                let (socket, address) = server.accept()?;
                println!("Accepting connection from {}", address.to_string());

                let mut c = Client { socket, address };
                let token = tokenmanager.allocate_token();

                poll.registry().register(
                    &mut c.socket,
                    token,
                    Interest::READABLE | Interest::WRITABLE,
                )?;
                clients.insert(token, c);
            }
            // event for existing client
            else if let Some(c) = clients.get_mut(&event.token()) {
                if event.is_readable() {
                    let mut message_buf: [u8; 160] = [0; 160];

                    match c.socket.read(&mut message_buf) {
                        Ok(0) => {
                            println!("Client {} disconnected.\n", c.address.to_string());
                            tokenmanager.free_token(event.token());
                            clients.remove(&event.token());
                        }
                        Ok(n) => {
                            if &message_buf[8..12] == "TST ".as_bytes() {
                                let length =
                                    u32::from_be_bytes(message_buf[0..4].try_into().unwrap());
                                let id = u32::from_be_bytes(message_buf[4..8].try_into().unwrap());
                                let message_type =
                                    str::from_utf8(message_buf[8..12].try_into().unwrap()).unwrap();
                                let payload =
                                    str::from_utf8(message_buf[12..n].try_into().unwrap()).unwrap();

                                println!(
                                    "TST message received from client {}: length = {length}; id = {id}; type = {message_type}; payload = {payload}",
                                    c.address.to_string()
                                );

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
                                println!("Received a non-TST message.")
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
