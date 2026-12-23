use std::collections::HashMap;

use common::logic::{MAX_COORDINATE, MAX_DRONE_SPEED, MIN_COORDINATE};

use crate::client::Client;

pub fn validate_username(
    clients: &HashMap<u64, Client>,
    client_id: u64,
    payload: &str,
) -> Result<(), &'static str> {
    if payload.is_empty() {
        return Err("missing username payload");
    }
    if payload.contains(char::is_whitespace) {
        return Err("username cannot contain whitespace");
    }

    // Own state first, so re-sending USR reports "already registered".
    match clients.get(&client_id) {
        None => return Err("client not found"),
        Some(c) if c.is_registered() => return Err("this client has already been registered"),
        Some(_) => {}
    }

    if clients.values().any(|c| c.username() == Some(payload)) {
        return Err("username already taken");
    }

    Ok(())
}

pub fn validate_move_position(x_pos: f32, y_pos: f32) -> Result<(), &'static str> {
    if !(MIN_COORDINATE..=MAX_COORDINATE).contains(&x_pos) {
        return Err("x is out of bounds");
    }

    if !(MIN_COORDINATE..=MAX_COORDINATE).contains(&y_pos) {
        return Err("y is out of bounds");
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
