use common::logic::{DroneStatus, Task};
use macroquad::texture::Texture2D;

#[derive(Debug, Clone)]
pub struct DroneState {
    pub x: f32,
    pub y: f32,
    pub vx: f32,
    pub vy: f32,
    pub status: DroneStatus,
    pub current_task: Option<Task>,
    pub texture: Option<Texture2D>,
}

impl DroneState {
    pub fn new(task: Task) -> DroneState {
        DroneState {
            x: task.start_x,
            y: task.start_y,
            vx: 0.0,
            vy: 0.0,
            status: DroneStatus::Idle,
            current_task: Some(task),
            texture: None,
        }
    }
}
