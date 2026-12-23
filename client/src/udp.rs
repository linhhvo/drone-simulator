use std::{collections::HashMap, io, net::SocketAddr, time::Duration};

use common::message::{MsgType, ProtocolMessage, UDP_RECV_BUFFER_SIZE, parse_datagram};
use tokio::net::UdpSocket;

pub const REGISTER_RETRY_INTERVAL: Duration = Duration::from_secs(2);

pub struct UdpChannel {
    socket: UdpSocket,
}

impl UdpChannel {
    pub async fn connect(server: SocketAddr) -> io::Result<UdpChannel> {
        let socket = UdpSocket::bind(("0.0.0.0", 0)).await?;
        socket.connect(server).await?;
        Ok(UdpChannel { socket })
    }

    async fn send(&self, msg_type: MsgType, id: u32, payload: String) -> io::Result<()> {
        let msg = ProtocolMessage::new(msg_type, id, payload)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        self.socket.send(&msg.to_bytes()).await?;
        Ok(())
    }

    /// Register UDP connection with the token received from server
    pub async fn register(&self, token: u64) -> io::Result<()> {
        self.send(MsgType::Udp, 0, token.to_string()).await
    }

    pub async fn send_pos(&self, seq: u32, payload: String) -> io::Result<()> {
        self.send(MsgType::Pos, seq, payload).await
    }

    pub async fn recv(&self) -> io::Result<Option<ProtocolMessage>> {
        let mut buf = [0u8; UDP_RECV_BUFFER_SIZE];
        let n = self.socket.recv(&mut buf).await?;
        Ok(parse_datagram(&buf[..n]).ok())
    }
}

/// Check if the received datagram is newer than the last datagram accepted
/// Drop out of order datagrams
/// last: drone_id -> last_seq_number
pub fn is_newer(last: &mut HashMap<u32, u32>, drone_id: u32, seq: u32) -> bool {
    match last.get(&drone_id) {
        Some(&l) if (seq.wrapping_sub(l) as i32) <= 0 => false,
        _ => {
            last.insert(drone_id, seq);
            true
        }
    }
}
