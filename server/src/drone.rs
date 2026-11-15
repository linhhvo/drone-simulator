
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

    pub fn update_position(&mut self, new_x: u32, new_y: u32) {
        self.x = Some(new_x);
        self.y = Some(new_y);
    }

    pub fn is_task_complete(&self) -> bool {
        if let Some(t) = self.current_task {
            if self.x.unwrap_or(0) == t.fin_x && self.y.unwrap_or(0) == t.fin_y {
                return true;
            }
        }
        false
    }

    pub fn update_status(&mut self, new_status: DroneStatus) {
        self.status = new_status
    }
}
