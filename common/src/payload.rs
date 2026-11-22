use std::{
    fmt::{Display, Formatter},
    str::FromStr,
};

use crate::logic::{DroneStatus, Task};

pub const COORD_USERNAME: &str = "coordinator";
pub const CHAT_CHANNEL: &str = "general";

#[derive(Debug, Clone, PartialEq)]
pub enum PayloadError {
    /// A field was absent
    Missing(&'static str),
    /// A field was present but couldn't be parsed as the expected type
    Invalid { field: &'static str, value: String },
    /// A float field parsed but was NaN or infinite
    NotFinite(&'static str),
}

impl Display for PayloadError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            PayloadError::Missing(field) => write!(f, "missing field '{field}'"),
            PayloadError::Invalid { field, value } => {
                write!(f, "invalid value '{value}' for field '{field}'")
            }
            PayloadError::NotFinite(field) => write!(f, "field '{field}' must be a finite number"),
        }
    }
}

impl std::error::Error for PayloadError {}

/// Take the next whitespace-separated token and parse it as `T`.
fn next_field<'a, T: FromStr>(
    parts: &mut impl Iterator<Item = &'a str>,
    field: &'static str,
) -> Result<T, PayloadError> {
    let raw = parts.next().ok_or(PayloadError::Missing(field))?;
    raw.parse().map_err(|_| PayloadError::Invalid {
        field,
        value: raw.to_string(),
    })
}

/// Like `next_field`, but also rejects NaN and infinity (which `f32::from_str` accepts).
fn next_f32<'a>(
    parts: &mut impl Iterator<Item = &'a str>,
    field: &'static str,
) -> Result<f32, PayloadError> {
    let v: f32 = next_field(parts, field)?;
    if v.is_finite() {
        Ok(v)
    } else {
        Err(PayloadError::NotFinite(field))
    }
}

pub struct PosPayload {
    pub drone_id: u32,
    pub x: f32,
    pub y: f32,
    pub vx: f32,
    pub vy: f32,
}

impl Display for PosPayload {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} {} {} {} {}",
            self.drone_id, self.x, self.y, self.vx, self.vy
        )
    }
}

impl FromStr for PosPayload {
    type Err = PayloadError;
    fn from_str(s: &str) -> Result<Self, PayloadError> {
        let mut parts = s.split_whitespace();
        let payload = PosPayload {
            drone_id: next_field(&mut parts, "drone_id")?,
            x: next_f32(&mut parts, "x")?,
            y: next_f32(&mut parts, "y")?,
            vx: next_f32(&mut parts, "vx")?,
            vy: next_f32(&mut parts, "vy")?,
        };

        Ok(payload)
    }
}

pub struct TskPayload {
    pub drone_id: u32,
    pub task: Task,
}

impl Display for TskPayload {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} {} {} {} {}",
            self.drone_id, self.task.start_x, self.task.start_y, self.task.fin_x, self.task.fin_y
        )
    }
}

impl FromStr for TskPayload {
    type Err = PayloadError;
    fn from_str(s: &str) -> Result<Self, PayloadError> {
        let mut parts = s.split_whitespace();
        let payload = TskPayload {
            drone_id: next_field(&mut parts, "drone_id")?,
            task: Task {
                start_x: next_f32(&mut parts, "start_x")?,
                start_y: next_f32(&mut parts, "start_y")?,
                fin_x: next_f32(&mut parts, "fin_x")?,
                fin_y: next_f32(&mut parts, "fin_y")?,
            },
        };

        Ok(payload)
    }
}

pub struct SttPayload {
    pub drone_id: u32,
    pub status: DroneStatus,
}

impl Display for SttPayload {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.drone_id, self.status)
    }
}

impl FromStr for SttPayload {
    type Err = PayloadError;
    fn from_str(s: &str) -> Result<Self, PayloadError> {
        let mut parts = s.split_whitespace();
        let payload = SttPayload {
            drone_id: next_field(&mut parts, "drone_id")?,
            status: next_field(&mut parts, "status")?,
        };

        Ok(payload)
    }
}

pub struct MapPayload {
    pub height: f32,
    pub width: f32,
    pub obstacle_count: u32,
}

impl Display for MapPayload {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {} {}", self.height, self.width, self.obstacle_count)
    }
}

impl FromStr for MapPayload {
    type Err = PayloadError;
    fn from_str(s: &str) -> Result<Self, PayloadError> {
        let mut parts = s.split_whitespace();
        let payload = MapPayload {
            height: next_f32(&mut parts, "height")?,
            width: next_f32(&mut parts, "width")?,
            obstacle_count: next_field(&mut parts, "obstacle_count")?,
        };

        Ok(payload)
    }
}

pub struct ObsPayload {
    pub x: f32,
    pub y: f32,
}

impl Display for ObsPayload {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.x, self.y)
    }
}

impl FromStr for ObsPayload {
    type Err = PayloadError;
    fn from_str(s: &str) -> Result<Self, PayloadError> {
        let mut parts = s.split_whitespace();
        let payload = ObsPayload {
            x: next_f32(&mut parts, "x")?,
            y: next_f32(&mut parts, "y")?,
        };

        Ok(payload)
    }
}

pub struct UsrReply {
    pub username: String,
    pub drone_id: u32,
    pub udp_token: u64,
}

impl Display for UsrReply {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {} {}", self.username, self.drone_id, self.udp_token)
    }
}

impl FromStr for UsrReply {
    type Err = PayloadError;
    fn from_str(s: &str) -> Result<Self, PayloadError> {
        let mut parts = s.split_whitespace();
        let payload = UsrReply {
            username: next_field(&mut parts, "username")?,
            drone_id: next_field(&mut parts, "drone_id")?,
            udp_token: next_field(&mut parts, "udp_token")?,
        };

        Ok(payload)
    }
}
