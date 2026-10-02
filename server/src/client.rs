use mio::net::TcpStream;
use std::net::SocketAddr;

pub struct Client {
    socket: TcpStream,
    address: SocketAddr,
    username: Option<String>,
    channels: Vec<String>,
}

impl Client {
    pub fn new(socket: TcpStream, address: SocketAddr) -> Client {
        Client {
            socket,
            address,
            username: None,
            channels: Vec::new(),
        }
    }

    pub fn socket(&mut self) -> &mut TcpStream {
        &mut self.socket
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }

    pub fn username(&self) -> Option<String> {
        self.username.clone()
    }

    pub fn channels(&self) -> Vec<String> {
        self.channels.clone()
    }
    pub fn register_user(&mut self, username: String, channel: String) {
        self.username = Some(username);
        self.channels.push(channel);
    }
}
