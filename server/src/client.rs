use crate::{drone::Drone, protocol::ProtocolMessage};
use std::{io::Result, net::SocketAddr};
use tokio::sync::mpsc;

#[derive(Debug)]
pub struct Client {
    tx: mpsc::Sender<ProtocolMessage>,
    address: SocketAddr,
    username: Option<String>,
    channels: Vec<String>,
    message_id: u32,
    drone: Option<Drone>,
}

impl Client {
    pub fn new(tx: mpsc::Sender<ProtocolMessage>, address: SocketAddr) -> Client {
        Client {
            tx,
            address,
            username: None,
            channels: Vec::new(),
            message_id: 0,
            drone: None,
        }
    }

    pub fn tx(&self) -> mpsc::Sender<ProtocolMessage> {
        self.tx.clone()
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

    pub fn register_user(&mut self, username: String, channel: String) -> Result<()> {
        self.username = Some(username);
        self.channels.push(channel);
        Ok(())
    }

    pub fn next_msg_id(&mut self) -> u32 {
        let id = self.message_id;
        self.message_id = self.message_id.wrapping_add(1);
        id
    }

    pub fn is_registered(&self) -> bool {
        self.username.is_some()
    }

    pub fn in_channel(&self, channel: &str) -> bool {
        self.channels.iter().any(|c| c == channel)
    }

    pub fn assign_drone(&mut self) {
        if self.username != Some(String::from("coordinator")) {
            self.drone = Some(Drone::new());
        }
    }
}
