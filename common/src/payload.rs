use serde::{Deserialize, Serialize};

#[derive(PartialEq, Eq, Debug, Clone, Copy, Serialize, Deserialize)]
pub enum DroneStatus {
    IDLE,
    STARTED,
    COMPLETED,
    DISCONNECTED,
}

#[derive(Debug, Clone, Copy)]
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

pub const COORD_USERNAME: &str = "coordinator";
