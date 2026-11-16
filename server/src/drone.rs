use tracing::debug;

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
    pub x: Option<f32>,
    pub y: Option<f32>,
    pub velocity: u32,
    pub status: DroneStatus,
    pub current_task: Option<Task>,
}

impl Drone {
    pub fn new(id: u32) -> Drone {
        Drone {
            drone_id: id,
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

    pub fn update_position(&mut self, new_x: f32, new_y: f32) -> Result<(), &'static str> {
        debug!(new_x, new_y);
        if let Some(t) = self.current_task {
            self.x = Some(new_x);
            self.y = Some(new_y);

            debug!(self.x, self.y, "after update");

            if self.x.unwrap_or(0.0) == t.fin_x && self.y.unwrap_or(0.0) == t.fin_y {
                debug!(self.x, self.y, "check completion");
                self.status = DroneStatus::COMPLETED
            }
            return Ok(());
        } else {
            return Err("no task assigned to this drone");
        }
    }
}
