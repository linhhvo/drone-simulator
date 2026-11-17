// connect to server as user coordinator
// generate a random task
// assign task to an idle drone

use rand::random_range;
use tokio::sync::mpsc::Sender;

use crate::{
    protocol::ProtocolMessage,
    shared_state::{LockExt, SharedState},
};

#[derive(Debug, Clone, Copy)]
pub struct Task {
    pub start_x: f32,
    pub start_y: f32,
    pub fin_x: f32,
    pub fin_y: f32,
}

impl Task {
    pub fn new(start_x: f32, start_y: f32, map_height: f32, map_width: f32) -> Task {
        Task {
            start_x: start_x,
            start_y: start_y,
            fin_x: random_range(1.0..map_width),
            fin_y: random_range(1.0..map_height),
        }
    }
}

pub const COORD_USERNAME: &str = "coordinator";

pub fn get_coordinator_client_id(state: &SharedState) -> Option<u64> {
    let clients = state.clients.lock_or_recover();

    clients
        .iter()
        .find(|c| c.1.username().is_some_and(|n| n == COORD_USERNAME))
        .map(|c| c.0.clone())
}

pub fn get_coordinator_client_tx(state: &SharedState) -> Option<Sender<ProtocolMessage>> {
    let clients = state.clients.lock_or_recover();

    clients
        .iter()
        .find(|c| c.1.username().is_some_and(|n| n == COORD_USERNAME))
        .map(|c| c.1.tx())
}
