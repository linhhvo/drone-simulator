use std::sync::atomic::Ordering::Relaxed;

use crate::{
    coordinator_client::COORD_USERNAME,
    drone::MAX_DRONE_SPEED,
    shared_state::{LockExt, SharedState},
};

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
        .register_user(payload, String::from("general"), drone_id)
        .map_err(|_| "failed to register user")?;

    Ok(drone_id)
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
    let drone = client.drone.ok_or("no drone assigned to this client")?;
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
