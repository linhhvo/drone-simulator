use crate::coordinator_client::Task;

#[derive(PartialEq, Eq, Debug, Clone, Copy, serde::Serialize)]
pub enum DroneStatus {
    IDLE,
    STARTED,
    COMPLETED,
    DISCONNECTED,
}

const FINISH_THRESHOLD: f32 = 0.5;
pub const MAX_DRONE_SPEED: f32 = 20.0; // this should be in sync with client speed

#[derive(Debug, Copy, Clone)]
pub struct Drone {
    pub drone_id: u32,
    pub x: f32,
    pub y: f32,
    pub vx: f32,
    pub vy: f32,
    pub status: DroneStatus,
    pub current_task: Option<Task>,
    pub udp_seq: u32,
}

impl Drone {
    pub fn new(id: u32) -> Drone {
        Drone {
            drone_id: id,
            x: 1.0,
            y: 1.0,
            vx: 0.0,
            vy: 0.0,
            status: DroneStatus::IDLE,
            current_task: None,
            udp_seq: 0,
        }
    }

    pub fn assign_task(&mut self, task: Task) {
        self.current_task = Some(task);
        self.x = task.start_x;
        self.y = task.start_y;
        self.status = DroneStatus::STARTED
    }

    pub fn update_position(
        &mut self,
        new_x: f32,
        new_y: f32,
        new_vx: f32,
        new_vy: f32,
    ) -> Result<(), &'static str> {
        self.udp_seq = self.udp_seq.wrapping_add(1);
        if let Some(t) = self.current_task {
            self.x = new_x;
            self.y = new_y;
            self.vx = new_vx;
            self.vy = new_vy;

            if (self.x - t.fin_x) * (self.x - t.fin_x) + (self.y - t.fin_y) * (self.y - t.fin_y)
                <= FINISH_THRESHOLD * FINISH_THRESHOLD
            {
                self.status = DroneStatus::COMPLETED;
                self.current_task = None;
            }
            Ok(())
        } else {
            Err("no task assigned to this drone")
        }
    }
}
