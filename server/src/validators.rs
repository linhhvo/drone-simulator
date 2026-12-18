use std::{fmt, sync::atomic::Ordering::Relaxed};

use common::{
    logic::{MAX_COORDINATE, MAX_DRONE_SPEED, MIN_COORDINATE},
    payload::COORD_USERNAME,
};

use crate::shared_state::{LockExt, SharedState};

#[derive(Debug, PartialEq, Eq)]
pub enum RegisterError {
    EmptyUsername,
    ContainsWhitespace,
    AlreadyRegistered,
    UsernameTaken,
    ClientNotFound,
}

impl fmt::Display for RegisterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::EmptyUsername => "missing username payload",
            Self::ContainsWhitespace => "username cannot contain whitespace",
            Self::AlreadyRegistered => "this client has already been registered",
            Self::UsernameTaken => "username already taken",
            Self::ClientNotFound => "client not found",
        })
    }
}

impl std::error::Error for RegisterError {}

/// Check if username in request USR message is available and register if username is available
/// Returns the ID of the client's newly assigned drone
pub fn validate_username(
    state: &SharedState,
    client_id: u64,
    payload: &str,
) -> core::result::Result<(Option<u32>, u64), RegisterError> {
    if payload.is_empty() {
        return Err(RegisterError::EmptyUsername);
    }
    if payload.contains(char::is_whitespace) {
        return Err(RegisterError::ContainsWhitespace);
    }

    let mut clients = state.clients.lock_or_recover();

    // Own state first, so re-sending USR reports "already registered".
    match clients.get(&client_id) {
        None => return Err(RegisterError::ClientNotFound),
        Some(c) if c.is_registered() => return Err(RegisterError::AlreadyRegistered),
        Some(_) => {}
    }

    if clients
        .values()
        .any(|c| c.username() == Some(payload.to_string()))
    {
        return Err(RegisterError::UsernameTaken);
    }

    let drone_id = (payload != COORD_USERNAME).then(|| state.next_drone_id.fetch_add(1, Relaxed));

    let client = clients
        .get_mut(&client_id)
        .ok_or(RegisterError::ClientNotFound)?;
    let udp_token = client.udp_token;
    client.register_user(payload.to_string(), drone_id);

    Ok((drone_id, udp_token))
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
