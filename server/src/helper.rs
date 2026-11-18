use std::sync::atomic::Ordering::Relaxed;

use tracing::warn;

use crate::{
    coordinator_client::COORD_USERNAME,
    drone::{DroneStatus, MAX_DRONE_SPEED},
    shared_state::{LockExt, SharedState},
};

/// Check if username in request USR message is available and register if username is available
/// Returns the ID of the client's newly assigned drone
pub fn validate_username(
    state: &SharedState,
    client_id: u64,
    payload: String,
) -> core::result::Result<Option<u32>, &'static str> {
    let mut clients = state.clients.lock_or_recover();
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
    if let Some(client) = state.clients.lock_or_recover().get(&client_id) {
        warn!("force disconnecting client {}", client.address());
        client.disconnect();
    }
}

/// Verify that the client sending message is connected, has a drone assigned to it and is trying to update position for its own drone
pub fn validate_drone(
    state: &SharedState,
    client_id: u64,
    target_drone_id: &str,
) -> core::result::Result<(), &'static str> {
    let clients = state.clients.lock_or_recover();
    // check that this client's drone is available and has an assigned task
    let client = clients.get(&client_id).ok_or("client not found")?;
    let drone = client.drone().ok_or("no drone assigned to this client")?;
    if drone.drone_id.to_string() != target_drone_id {
        return Err("invalid drone");
    }
    Ok(())
}

// Verify that the updated position coordinates are valid type and are within map bound
pub fn validate_move_position(
    state: &SharedState,
    x_pos: &str,
    y_pos: &str,
) -> core::result::Result<(f32, f32), &'static str> {
    let map = state.map.lock_or_recover();
    let x: f32 = x_pos.parse().map_err(|_| "invalid position x value")?;
    let y: f32 = y_pos.parse().map_err(|_| "invalid position y value")?;
    if !(1.0..=map.width).contains(&x) {
        return Err("x is out of map bound");
    }

    if !(1.0..=map.height).contains(&y) {
        return Err("y is out of map bound");
    }

    Ok((x, y))
}

pub fn validate_velocity(x_vel: &str, y_vel: &str) -> Result<(f32, f32), &'static str> {
    let vx: f32 = x_vel.parse().map_err(|_| "invalid velocity x value")?;
    let vy: f32 = y_vel.parse().map_err(|_| "invalid velocity y value")?;

    if !vx.is_finite() || !vy.is_finite() {
        return Err("velocity must be a finite number");
    }

    if vx * vx + vy * vy > MAX_DRONE_SPEED * MAX_DRONE_SPEED {
        return Err("velocity exceeds maximum drone speed");
    }

    Ok((vx, vy))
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
        .drone_mut()
        .ok_or("no drone assigned to this client")?;

    if d.drone_id.to_string() != parts[0] {
        return Err("invalid drone");
    }
    // update drone's position and update status if the assigned task is completed
    d.update_position(new_x, new_y, new_vx, new_vy)?;

    Ok(d.status)
}
