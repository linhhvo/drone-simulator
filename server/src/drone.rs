use common::{
    logic::{DroneStatus, FINISH_THRESHOLD, Task},
    payload::PosPayload,
};

#[derive(Debug, Copy, Clone)]
pub struct Drone {
    pub drone_id: u32,
    pub x: f32,
    pub y: f32,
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

    /// Return the outgoing sequence only when the drone has an active task.
    pub fn update_position(&mut self, pos: &PosPayload) -> Option<u32> {
        let task = self.current_task?;
        self.udp_seq = self.udp_seq.wrapping_add(1);
        self.x = pos.x;
        self.y = pos.y;

        let dx = self.x - task.fin_x;
        let dy = self.y - task.fin_y;
        if dx * dx + dy * dy <= FINISH_THRESHOLD * FINISH_THRESHOLD {
            self.status = DroneStatus::Completed;
            self.current_task = None;
        }
        Some(self.udp_seq)
    }
}
