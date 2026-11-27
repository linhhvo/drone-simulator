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

pub struct MsgPayload {
    pub sender: String,
    pub channel: String,
    pub content: String,
}

impl Display for MsgPayload {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {} {}", self.sender, self.channel, self.content)
    }
}

impl FromStr for MsgPayload {
    type Err = PayloadError;
    fn from_str(s: &str) -> Result<Self, PayloadError> {
        let mut parts = s.splitn(3, ' ');
        let payload = MsgPayload {
            sender: next_field(&mut parts, "sender")?,
            channel: next_field(&mut parts, "channel")?,
            content: next_field(&mut parts, "content")?,
        };

        Ok(payload)
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pos_reports_which_field_is_missing() {
        let cases = [
            ("", "drone_id"),
            ("1", "x"),
            ("1 2", "y"),
            ("1 2 3", "vx"),
            ("1 2 3 4", "vy"),
        ];
        for (input, field) in cases {
            assert_eq!(
                input.parse::<PosPayload>().err(),
                Some(PayloadError::Missing(field)),
                "input {input:?}"
            );
        }
    }

    #[test]
    fn pos_rejects_non_numeric_fields() {
        assert_eq!(
            "1 abc 3 4 5".parse::<PosPayload>().err(),
            Some(PayloadError::Invalid {
                field: "x",
                value: "abc".to_string()
            })
        );
        assert_eq!(
            "1 2 3 4 5,5".parse::<PosPayload>().err(),
            Some(PayloadError::Invalid {
                field: "vy",
                value: "5,5".to_string()
            })
        );
    }

    #[test]
    fn pos_rejects_bad_drone_ids() {
        for bad in ["-1", "1.5", "abc", "4294967296"] {
            let input = format!("{bad} 1 1 0 0");
            assert!(
                matches!(
                    input.parse::<PosPayload>().err(),
                    Some(PayloadError::Invalid {
                        field: "drone_id",
                        ..
                    })
                ),
                "drone id {bad:?} should be rejected"
            );
        }
    }

    #[test]
    fn pos_rejects_nan_and_infinity_in_every_float_field() {
        for bad in ["NaN", "nan", "inf", "-inf", "infinity", "-Infinity"] {
            for (idx, field) in ["x", "y", "vx", "vy"].into_iter().enumerate() {
                let mut parts = ["1", "1", "1", "1", "1"].map(String::from);
                parts[idx + 1] = bad.to_string();
                let input = parts.join(" ");
                assert_eq!(
                    input.parse::<PosPayload>().err(),
                    Some(PayloadError::NotFinite(field)),
                    "input {input:?}"
                );
            }
        }
    }

    #[test]
    fn usr_reply_rejects_bad_input() {
        assert_eq!(
            "".parse::<UsrReply>().err(),
            Some(PayloadError::Missing("username"))
        );
        assert_eq!(
            "cookie".parse::<UsrReply>().err(),
            Some(PayloadError::Missing("drone_id"))
        );
        assert_eq!(
            "cookie 1".parse::<UsrReply>().err(),
            Some(PayloadError::Missing("udp_token"))
        );
        assert!(matches!(
            "cookie 1 -5".parse::<UsrReply>().err(),
            Some(PayloadError::Invalid {
                field: "udp_token",
                ..
            })
        ));
    }
}
