use common::{message::ProtocolMessage, payload::COORD_USERNAME};
use tokio::sync::mpsc::Sender;

use crate::shared_state::{LockExt, SharedState};

pub fn get_coordinator_client_id(state: &SharedState) -> Option<u64> {
    let clients = state.clients.lock_or_recover();

    clients
        .iter()
        .find(|c| c.1.username().is_some_and(|n| n == COORD_USERNAME))
        .map(|c| *c.0)
}

pub fn get_coordinator_client_tx(state: &SharedState) -> Option<Sender<ProtocolMessage>> {
    let clients = state.clients.lock_or_recover();

    clients
        .iter()
        .find(|c| c.1.username().is_some_and(|n| n == COORD_USERNAME))
        .map(|c| c.1.tx())
}
