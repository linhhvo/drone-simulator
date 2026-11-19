use crate::drone::Drone;
use common::{logic::Task, message::ProtocolMessage};
use std::{
    io,
    net::SocketAddr,
    time::{Duration, Instant},
};
use stdrandom::random_u64;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::debug;

#[derive(Debug)]
pub struct Client {
    tx: mpsc::Sender<ProtocolMessage>,
    pub address: SocketAddr,
    pub cancel_token: CancellationToken,
    username: Option<String>,
    channels: Vec<String>,
    message_id: u32,
    pub drone: Option<Drone>,
    pub udp_token: u64,
    pub udp_address: Option<SocketAddr>,
    pub last_udp_seq: Option<u32>,
    pub udp_last_seen: Option<Instant>,
}

impl Client {
    pub fn new(tx: mpsc::Sender<ProtocolMessage>, address: SocketAddr) -> Client {
        Client {
            tx,
            address,
            cancel_token: CancellationToken::new(),
            username: None,
            channels: Vec::new(),
            message_id: 0,
            drone: None,
            udp_token: random_u64(),
            udp_address: None,
            last_udp_seq: None,
            udp_last_seen: None,
        }
    }

    pub fn tx(&self) -> mpsc::Sender<ProtocolMessage> {
        self.tx.clone()
    }

    pub fn username(&self) -> Option<String> {
        self.username.clone()
    }

    /// Shut down this client's tasks
    pub fn disconnect(&self) {
        self.cancel_token.cancel();
    }

    pub fn register_user(
        &mut self,
        username: String,
        channel: String,
        drone_id: Option<u32>,
    ) -> io::Result<()> {
        self.username = Some(username);
        self.channels.push(channel);

        if let Some(d) = drone_id {
            self.drone = Some(Drone::new(d));
        };

        debug!(
            address = format!("{:?}", self.address),
            username = format!("{:?}", self.username),
            channels = format!("{:?}", self.channels),
            drone = format!("{:?}", self.drone),
            "client info"
        );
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

    pub fn assign_task(&mut self, task: Task) -> Result<(), &'static str> {
        let drone = self
            .drone
            .as_mut()
            .ok_or("no drone assigned to this client")?;

        if drone.current_task.is_some() {
            return Err("this drone already has an assigned task");
        }

        drone.assign_task(task);
        debug!(
            address = format!("{:?}", self.address),
            username = format!("{:?}", self.username),
            channels = format!("{:?}", self.channels),
            drone = format!("{:?}", self.drone),
            "client info"
        );
        Ok(())
    }

    pub fn accept_udp_seq(&mut self, seq: u32) -> bool {
        match self.last_udp_seq {
            Some(last) if (seq.wrapping_sub(last) as i32) <= 0 => false,
            _ => {
                self.last_udp_seq = Some(seq);
                true
            }
        }
    }

    /// The UDP address, but only if it was heard from within `max_age`.
    pub fn live_udp_addr(&self, max_age: Duration) -> Option<SocketAddr> {
        match (self.udp_address, self.udp_last_seen) {
            (Some(a), Some(t)) if t.elapsed() <= max_age => Some(a),
            _ => None,
        }
    }
}
