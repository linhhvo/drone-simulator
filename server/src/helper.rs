use std::sync::atomic::Ordering::Relaxed;

use tracing::warn;

use crate::{coordinator_client::COORD_USERNAME, shared_state::SharedState};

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
    if client.is_registered() {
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

/// Drop client connection when server cannot send message via the client's channel
pub fn disconnect_client(state: &SharedState, client_id: u64) {
    if let Some(client) = state.clients.lock().unwrap().get(&client_id) {
        warn!("force disconnecting client {}", client.address());
        client.disconnect();
    }
}

/// Verify that the client sending message is connected, has a drone assigned to it and is trying to update position for its own drone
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
    Ok(())
}

// Verify that the updated position coordinates are valid type and are within map bound
pub fn check_move_position(
    state: &SharedState,
    x_pos: &str,
    y_pos: &str,
) -> core::result::Result<(f32, f32), &'static str> {
    let map = state.map.lock().unwrap();
    let x: f32 = x_pos.parse().map_err(|_| "invalid x value")?;
    let y: f32 = y_pos.parse().map_err(|_| "invalid y value")?;
    if x < 1.0 || x > map.width {
        return Err("x is out of map bound");
    }

    if y < 1.0 || y > map.height {
        return Err("y is out of map bound");
    }

    Ok((x, y))
}

pub fn update_drone_position(
    state: &SharedState,
    client_id: u64,
    pos_payload: &str,
) -> Result<(), &'static str> {
    let parts: Vec<&str> = pos_payload.splitn(3, ' ').collect();
    // send ERR message to client if missing any payload component
    if parts.len() < 3 {
        state.metrics.lock().unwrap().add_error_event();
        warn!("missing information in payload");
        return Err(
            "missing information in payload -- payload format should be <drone_id> <x_position> <y_position>",
        );
    }

    // verify that the new position coordinates are valid numbers and within map bound
    let (new_x, new_y) = check_move_position(state, parts[1], parts[2])?;

    // verify that the client is updating position for its own drone
    let mut clients = state.clients.lock().unwrap();
    let client = clients.get_mut(&client_id).ok_or("client not found")?;
    if let Some(d) = client.drone().as_mut() {
        if d.drone_id.to_string() != parts[0] {
            return Err("invalid drone");
        }
        // update drone's position and update status if the assigned task is completed
        return d.update_position(new_x, new_y);
    } else {
        return Err("no drone assigned to this client");
    }
}
