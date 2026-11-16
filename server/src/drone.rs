use crate::coordinator_client::Task;

#[derive(PartialEq, Eq, Debug, Clone, Copy, serde::Serialize)]
pub enum DroneStatus {
    IDLE,
    STARTED,
    COMPLETED,
    DISCONNECTED,
}

const FINISH_THRESHOLD: f32 = 0.5;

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
            x: Some(1.0),
            y: Some(1.0),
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
        if let Some(t) = self.current_task {
            self.x = Some(new_x);
            self.y = Some(new_y);

            if (self.x.unwrap_or(0.0) - t.fin_x).abs() < FINISH_THRESHOLD
                && (self.y.unwrap_or(0.0) - t.fin_y).abs() < FINISH_THRESHOLD
            {
                self.status = DroneStatus::COMPLETED;
                self.current_task = None;
            }
            return Ok(());
        } else {
            return Err("no task assigned to this drone");
        }
    }
}
