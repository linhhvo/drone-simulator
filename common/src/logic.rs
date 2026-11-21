use std::{
    fmt::{Display, Formatter},
    str::FromStr,
};

use serde::{Deserialize, Serialize};

pub const FINISH_THRESHOLD: f32 = 0.75;
pub const OBSTACLE_RADIUS: f32 = 3.0;
pub const MAX_DRONE_SPEED: f32 = 20.0;
pub const EDGE_MARGIN: f32 = OBSTACLE_RADIUS;
pub const DRONE_COLLISION_RADIUS: f32 = 2.0;
/// Closest a drone centre may get to an obstacle centre.
pub const MIN_OBSTACLE_DISTANCE: f32 = OBSTACLE_RADIUS + DRONE_COLLISION_RADIUS;

#[derive(PartialEq, Eq, Debug, Clone, Copy, Serialize, Deserialize)]
pub enum DroneStatus {
    Idle,
    Started,
    Completed,
    Disconnected,
}

impl DroneStatus {
    fn as_str(&self) -> &'static str {
        match self {
            DroneStatus::Idle => "Idle",
            DroneStatus::Started => "Started",
            DroneStatus::Completed => "Completed",
            DroneStatus::Disconnected => "Disconnected",
        }
    }
}

impl FromStr for DroneStatus {
    type Err = ();
    fn from_str(s: &str) -> Result<Self, ()> {
        Ok(match s {
            "Idle" => DroneStatus::Idle,
            "Started" => DroneStatus::Started,
            "Completed" => DroneStatus::Completed,
            "Disconnected" => DroneStatus::Disconnected,
            _ => return Err(()),
        })
    }
}

impl Display for DroneStatus {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Task {
    pub start_x: f32,
    pub start_y: f32,
    pub fin_x: f32,
    pub fin_y: f32,
}

impl Task {
    pub fn new(start_x: f32, start_y: f32, fin_x: f32, fin_y: f32) -> Task {
        Task {
            start_x,
            start_y,
            fin_x,
            fin_y,
        }
    }
}
