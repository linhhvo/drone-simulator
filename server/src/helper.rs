use std::sync::atomic::Ordering::Relaxed;

use tokio::sync::mpsc;
use tracing::warn;

use crate::{
    coordinator_client::COORD_USERNAME, protocol::ProtocolMessage, shared_state::SharedState,
};

/// Check if username in request USR message is available and register if username is available
pub fn check_username(
    state: &SharedState,
    client_id: u64,
    payload: String,
) -> core::result::Result<Option<u32>, &'static str> {
    let mut clients = state.clients.lock().unwrap();
    let username_taken = clients
        .values()
        .any(|c| c.username().as_deref() == Some(payload.as_str()));
    if username_taken {
        return Err("username already taken");
    }

    let client = clients.get_mut(&client_id).ok_or("client not found")?;
    if client.username().is_some() {
        return Err("already registered");
    }

    let drone_id = if payload == COORD_USERNAME {
        None
    } else {
        Some(state.next_drone_id.fetch_add(1, Relaxed))
    };

    client
        .register_user(payload, String::from("general"), drone_id)
        .map_err(|e| {
            warn!("failed to register user: {:?}", e);
            "failed to register user"
        })?;

    Ok(drone_id)
}

/// Gets all clients that are in the channel to broadcast message.
/// Returns the sender client's username and a vector of recipient's client ID, channel senders and message ID
pub fn get_broadcast_recipients(
    state: &SharedState,
    client_id: u64,
    channel: &str,
) -> core::result::Result<(String, Vec<(u64, mpsc::Sender<ProtocolMessage>, u32)>), &'static str> {
    if !state
        .available_channels
        .lock()
        .unwrap()
        .contains(&channel.to_string())
    {
        return Err("invalid channel");
    }

    let mut clients = state.clients.lock().unwrap();

    let sender = clients
        .get(&client_id)
        .ok_or("client not found")?
        .username()
        .ok_or("user is not registered for this client")?;

    let recipients = clients
        .iter_mut()
        .filter(|(_, c)| c.is_registered() && c.in_channel(channel))
        .map(|(id, c)| (*id, c.tx(), c.next_msg_id()))
        .collect();

    Ok((sender, recipients))
}

pub fn disconnect_client(state: &SharedState, client_id: u64) {
    if let Some(client) = state.clients.lock().unwrap().get(&client_id) {
        warn!("force disconnecting client {}", client.address());
        client.disconnect();
    }
}

pub fn check_drone(
    state: &SharedState,
    client_id: u64,
    target_drone_id: &str,
) -> core::result::Result<(), &'static str> {
    let mut clients = state.clients.lock().unwrap();
    // check that this client's drone is available and has an assigned task
    let client = clients.get_mut(&client_id).ok_or("client not found")?;
    let drone = client.drone().ok_or("no drone assigned to this client")?;
    if drone.drone_id.to_string() != target_drone_id {
        return Err("invalid drone");
    }
    if drone.current_task.is_none() {
        return Err("no task assigned to drone");
    }
    Ok(())
}

pub fn check_move_position(
    state: &SharedState,
    x_pos: &str,
    y_pos: &str,
) -> core::result::Result<(), &'static str> {
    let map = state.map.lock().unwrap();
    let x: u32 = x_pos.parse().map_err(|_| "invalid x value")?;
    let y: u32 = y_pos.parse().map_err(|_| "invalid y value")?;
    if x < 1 || x > map.width {
        return Err("x is out of map bound");
    }

    if y < 1 || y > map.height {
        return Err("y is out of map bound");
    }

    Ok(())
}
