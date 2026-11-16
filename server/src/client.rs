use crate::{coordinator_client::Task, drone::Drone, protocol::ProtocolMessage};
use std::{io, net::SocketAddr};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::debug;

#[derive(Debug)]
pub struct Client {
    tx: mpsc::Sender<ProtocolMessage>,
    address: SocketAddr,
    cancel: CancellationToken,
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
            cancel: CancellationToken::new(),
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

    pub fn cancel_token(&self) -> CancellationToken {
        self.cancel.clone()
    }

    /// Shut down this client's tasks
    pub fn disconnect(&self) {
        self.cancel.cancel();
    }

    pub fn username(&self) -> Option<String> {
        self.username.clone()
    }

    pub fn channels(&self) -> Vec<String> {
        self.channels.clone()
    }

    pub fn drone(&self) -> Option<&Drone> {
        self.drone.as_ref()
    }

    pub fn drone_mut(&mut self) -> Option<&mut Drone> {
        self.drone.as_mut()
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
}
