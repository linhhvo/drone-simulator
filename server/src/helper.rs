use std::{net::SocketAddr, time::Duration};

use common::{
    logic::DroneStatus,
    message::ProtocolMessage,
    payload::{CHAT_CHANNEL, PosPayload},
};
use tokio::sync::mpsc::Sender;
use tracing::warn;

use crate::{
    shared_state::{LockExt, SharedState},
    validators::{validate_move_position, validate_velocity},
};

/// Drop client connection when server cannot send message via the client's channel
pub fn disconnect_client(state: &SharedState, client_id: u64) {
    if let Some(client) = state.clients.lock_or_recover().get(&client_id) {
        warn!("force disconnecting client {}", client.address);
        client.disconnect();
    }
}

pub fn update_drone_position(
    state: &SharedState,
    client_id: u64,
    payload: &str,
) -> Result<(PosPayload, DroneStatus), String> {
    let pos = payload.parse::<PosPayload>().map_err(|e| e.to_string())?;

    // verify that the new position coordinates are valid numbers and within map bound
    validate_move_position(state, pos.x, pos.y)?;
    validate_velocity(pos.vx, pos.vy)?;

    // verify that the client is updating position for its own drone
    let mut clients = state.clients.lock_or_recover();
    let client = clients.get_mut(&client_id).ok_or("client not found")?;
    let d = client
        .drone
        .as_mut()
        .ok_or("no drone assigned to this client")?;

    if d.drone_id != pos.drone_id {
        return Err("invalid drone".to_string());
    }
    // update drone's position and update status if the assigned task is completed
    d.update_position(&pos)?;

    Ok((pos, d.status))
}

pub fn broadcast_pos_groups(
    state: &SharedState,
    sender_id: u64,
) -> (u32, Vec<SocketAddr>, Vec<(u64, Sender<ProtocolMessage>)>) {
    let clients = state.clients.lock_or_recover();
    let udp_seq = clients
        .get(&sender_id)
        .and_then(|c| c.drone)
        .map_or(0, |d| d.udp_seq);

    let mut udp_clients = Vec::new();
    let mut tcp_clients: Vec<(u64, Sender<ProtocolMessage>)> = Vec::new();

    for (&id, client) in clients.iter() {
        if id == sender_id || !client.is_registered() || !client.in_channel(CHAT_CHANNEL) {
            continue;
        }
        match client.live_udp_addr(Duration::from_secs(30)) {
            Some(a) => udp_clients.push(a),
            None => tcp_clients.push((id, client.tx())),
        }
    }

    (udp_seq, udp_clients, tcp_clients)
}

/// Position and status of every registered drone except the `exclude`.
pub fn drone_snapshot(state: &SharedState, exclude: u64) -> Vec<(PosPayload, DroneStatus)> {
    state
        .clients
        .lock_or_recover()
        .iter()
        .filter(|&(&id, _)| id != exclude)
        .filter_map(|(_, c)| c.drone)
        .map(|d| {
            (
                PosPayload {
                    drone_id: d.drone_id,
                    x: d.x,
                    y: d.y,
                    vx: d.vx,
                    vy: d.vy,
                },
                d.status,
            )
        })
        .collect()
}
