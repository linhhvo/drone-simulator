use std::sync::atomic::Ordering::Relaxed;

use common::{
    logic::{EDGE_MARGIN, MAX_DRONE_SPEED},
    payload::{CHAT_CHANNEL, COORD_USERNAME},
};

use crate::shared_state::{LockExt, SharedState};

const MIN_MAP_SIZE: f32 = 100.0;
const MAX_MAP_SIZE: f32 = 1_000.0;

pub fn map_size_in_range(s: &str) -> Result<f32, String> {
    let v: f32 = s
        .parse()
        .map_err(|_| format!("`{s}` is not a valid number"))?;
    if (MIN_MAP_SIZE..=MAX_MAP_SIZE).contains(&v) {
        Ok(v)
    } else {
        Err(format!("must be between {MIN_MAP_SIZE} and {MAX_MAP_SIZE}"))
    }
}

/// Check if username in request USR message is available and register if username is available
/// Returns the ID of the client's newly assigned drone
pub fn validate_username(
    state: &SharedState,
    client_id: u64,
    payload: String,
) -> core::result::Result<Option<u32>, &'static str> {
    if payload.contains(char::is_whitespace) {
        return Err("username cannot contain whitespace");
    }

    let mut clients = state.clients.lock_or_recover();
    let username_taken = clients
        .values()
        .any(|c| c.username() == Some(payload.clone()));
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
        .register_user(payload, CHAT_CHANNEL.to_string(), drone_id)
        .map_err(|_| "failed to register user")?;

    Ok(drone_id)
}

// Verify that the updated position coordinates are valid type and are within map bound
pub fn validate_move_position(
    state: &SharedState,
    x_pos: f32,
    y_pos: f32,
) -> core::result::Result<(), &'static str> {
    let map = state.map.lock_or_recover();
    if !(EDGE_MARGIN..=map.width - EDGE_MARGIN).contains(&x_pos) {
        return Err("x is out of map bound");
    }

    if !(EDGE_MARGIN..=map.height - EDGE_MARGIN).contains(&y_pos) {
        return Err("y is out of map bound");
    }

    Ok(())
}

pub fn validate_velocity(x_vel: f32, y_vel: f32) -> Result<(), &'static str> {
    if !x_vel.is_finite() || !y_vel.is_finite() {
        return Err("velocity must be a finite number");
    }

    if x_vel * x_vel + y_vel * y_vel > MAX_DRONE_SPEED * MAX_DRONE_SPEED {
        return Err("velocity exceeds maximum drone speed");
    }

    Ok(())
}
