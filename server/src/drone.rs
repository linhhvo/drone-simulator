use stdrandom::random_u32;

use crate::coordinator_client::Task;

#[derive(Debug, Clone, Copy, serde::Serialize)]
pub enum DroneStatus {
    IDLE,
    STARTED,
    COMPLETED,
    DISCONNECTED,
}

#[derive(Debug, Copy, Clone)]
pub struct Drone {
    pub drone_id: u32,
    pub x: Option<u32>,
    pub y: Option<u32>,
    pub velocity: u32,
    pub status: DroneStatus,
    pub current_task: Option<Task>,
}

impl Drone {
    pub fn new() -> Drone {
        Drone {
            drone_id: random_u32(),
            x: None,
            y: None,
            velocity: 0,
            status: DroneStatus::IDLE,
            current_task: None,
        }
    }

    pub fn assign_task(&mut self, task: Task) {
        self.current_task = Some(task);
        self.x = Some(task.start_x);
        self.y = Some(task.start_y);
        self.status = DroneStatus::STARTED
    }
}
