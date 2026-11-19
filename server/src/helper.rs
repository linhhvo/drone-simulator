use std::{net::SocketAddr, time::Duration};

use common::{message::ProtocolMessage, payload::DroneStatus};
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
    pos_payload: &str,
) -> Result<DroneStatus, &'static str> {
    let parts: Vec<&str> = pos_payload.split_whitespace().collect();
    // send ERR message to client if missing any payload component
    if parts.len() < 5 {
        state.metrics.lock_or_recover().add_error_event();
        warn!("missing information in payload");
        return Err(
            "missing information in payload -- payload format should be <drone_id> <position_x> <position_y> <velocity_x> <velocity_y>",
        );
    }

    // verify that the new position coordinates are valid numbers and within map bound
    let (new_x, new_y) = validate_move_position(state, parts[1], parts[2])?;
    let (new_vx, new_vy) = validate_velocity(parts[3], parts[4])?;

    // verify that the client is updating position for its own drone
    let mut clients = state.clients.lock_or_recover();
    let client = clients.get_mut(&client_id).ok_or("client not found")?;
    let d = client
        .drone
        .as_mut()
        .ok_or("no drone assigned to this client")?;

    if d.drone_id.to_string() != parts[0] {
        return Err("invalid drone");
    }
    // update drone's position and update status if the assigned task is completed
    d.update_position(new_x, new_y, new_vx, new_vy)?;

    Ok(d.status)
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
        if id == sender_id || !client.is_registered() || !client.in_channel("general") {
            continue;
        }
        match client.live_udp_addr(Duration::from_secs(30)) {
            Some(a) => udp_clients.push(a),
            None => tcp_clients.push((id, client.tx())),
        }
    }

    (udp_seq, udp_clients, tcp_clients)
}
