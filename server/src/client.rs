use crate::drone::Drone;
use common::{logic::Task, message::ProtocolMessage};
use std::{
    collections::VecDeque,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use stdrandom::random_u64;
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;
use tracing::debug;

#[derive(Debug)]
pub struct Client {
    tx: mpsc::Sender<ProtocolMessage>,
    positions: VecDeque<(u32, ProtocolMessage)>,
    pub position_ready: Arc<Notify>,
    pub address: SocketAddr,
    pub cancel_token: CancellationToken,
    username: Option<String>,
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
            positions: VecDeque::new(),
            position_ready: Arc::new(Notify::new()),
            address,
            cancel_token: CancellationToken::new(),
            username: None,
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

    pub fn username(&self) -> Option<&str> {
        self.username.as_deref()
    }

    // Replace in place so a fast publisher cannot push another drone to the back.
    pub fn queue_position(&mut self, id: u32, msg: ProtocolMessage) {
        if let Some((_, pending)) = self.positions.iter_mut().find(|(key, _)| *key == id) {
            *pending = msg;
        } else {
            self.positions.push_back((id, msg));
            self.position_ready.notify_one();
        }
    }

    pub fn clear_position(&mut self, id: u32) {
        self.positions.retain(|(key, _)| *key != id);
    }

    pub fn take_position(&mut self) -> Option<ProtocolMessage> {
        let (_, msg) = self.positions.pop_front()?;
        if !self.positions.is_empty() {
            self.position_ready.notify_one();
        }
        Some(msg)
    }

    /// Shut down this client's tasks
    pub fn disconnect(&self) {
        self.cancel_token.cancel();
    }

    pub fn register_user(&mut self, username: String, drone_id: Option<u32>) {
        self.username = Some(username);

        if let Some(d) = drone_id {
            self.drone = Some(Drone::new(d));
        };

        debug!(
            address = format!("{:?}", self.address),
            username = format!("{:?}", self.username),
            drone = ?self.drone,
            "client info"
        );
    }

    pub fn next_msg_id(&mut self) -> u32 {
        let id = self.message_id;
        self.message_id = self.message_id.wrapping_add(1);
        id
    }

    pub fn is_registered(&self) -> bool {
        self.username.is_some()
    }

    pub fn assign_task(&mut self, task: Task) -> Result<u32, &'static str> {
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
            drone = ?drone,
            "client info"
        );
        Ok(drone.udp_seq)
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
