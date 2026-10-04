use mio::net::TcpStream;
use std::net::SocketAddr;

pub struct Client {
    socket: TcpStream,
    address: SocketAddr,
    username: Option<String>,
    channels: Vec<String>,
    pending_buffer: Vec<u8>,
}

impl Client {
    pub fn new(socket: TcpStream, address: SocketAddr) -> Client {
        Client {
            socket,
            address,
            username: None,
            channels: Vec::new(),
            pending_buffer: Vec::new(),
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

    pub fn pending_buffer(&self) -> Vec<u8> {
        self.pending_buffer.clone()
    }

    pub fn add_read_bytes(&mut self, read_buf: &mut Vec<u8>) {
        self.pending_buffer.append(read_buf);
    }

    pub fn remove_parsed_bytes(&mut self, n: usize) {
        self.pending_buffer = self.pending_buffer.split_at(n).1.to_vec();
    }

    pub fn register_user(&mut self, username: String, channel: String) {
        self.username = Some(username);
        self.channels.push(channel);
    }
}
