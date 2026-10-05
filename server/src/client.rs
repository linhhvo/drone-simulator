use mio::net::TcpStream;
use std::net::SocketAddr;
use tracing::debug;

#[derive(Debug)]
pub struct Client {
    socket: TcpStream,
    address: SocketAddr,
    username: Option<String>,
    channels: Vec<String>,
    pending_buffer: Vec<u8>,
    message_id: u32,
}

impl Client {
    pub fn new(socket: TcpStream, address: SocketAddr) -> Client {
        Client {
            socket,
            address,
            username: None,
            channels: Vec::new(),
            pending_buffer: Vec::new(),
            message_id: 0,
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

    pub fn msg_id(&self) -> u32 {
        self.message_id
    }

    pub fn add_read_bytes(&mut self, read_buf: &mut Vec<u8>) {
        debug!(
            bytes = format!("{:?}", read_buf),
            "adding read buffer to client's pending buffer"
        );
        self.pending_buffer.append(read_buf);
    }

    pub fn remove_parsed_bytes(&mut self, n: usize) -> Vec<u8> {
        self.pending_buffer.drain(..n).collect()
    }

    pub fn register_user(&mut self, username: String, channel: String) {
        self.username = Some(username);
        self.channels.push(channel);
    }

    pub fn increment_msg_id(&mut self) {
        self.message_id += 1
    }
}
