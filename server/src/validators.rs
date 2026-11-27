use std::{fmt, sync::atomic::Ordering::Relaxed};

use common::{
    logic::{EDGE_MARGIN, MAX_DRONE_SPEED},
    payload::{CHAT_CHANNEL, COORD_USERNAME},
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
    client.register_user(payload.to_string(), CHAT_CHANNEL.to_string(), drone_id);

    Ok((drone_id, udp_token))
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
