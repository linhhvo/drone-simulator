use common::{
    logic::{DroneStatus, FINISH_THRESHOLD, Task},
    payload::PosPayload,
};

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
            x: 0.0,
            y: 0.0,
            vx: 0.0,
            vy: 0.0,
            status: DroneStatus::Idle,
            current_task: None,
            udp_seq: 0,
        }
    }

    pub fn assign_task(&mut self, task: Task) {
        self.udp_seq = self.udp_seq.wrapping_add(1);
        self.current_task = Some(task);
        self.x = task.start_x;
        self.y = task.start_y;
        self.status = DroneStatus::Started
    }

    pub fn update_position(&mut self, updated_pos: &PosPayload) -> Result<(), String> {
        self.udp_seq = self.udp_seq.wrapping_add(1);
        if let Some(t) = self.current_task {
            self.x = updated_pos.x;
            self.y = updated_pos.y;
            self.vx = updated_pos.vx;
            self.vy = updated_pos.vy;

            if (self.x - t.fin_x) * (self.x - t.fin_x) + (self.y - t.fin_y) * (self.y - t.fin_y)
                <= FINISH_THRESHOLD * FINISH_THRESHOLD
            {
                self.status = DroneStatus::Completed;
                self.current_task = None;
            }
            Ok(())
        } else {
            Err("no task assigned".to_string())
        }
    }
}
