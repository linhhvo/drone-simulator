use stdrandom::random_u32;

#[derive(Debug)]
pub enum DroneStatus {
    IDLE,
    STARTED,
    COMPLETED,
    DISCONNECTED,
}

#[derive(Debug)]
pub struct Drone {
    pub drone_id: u32,
    pub x: Option<u32>,
    pub y: Option<u32>,
    pub velocity: u32,
    pub status: DroneStatus,
    pub current_task: Option<Task>,
}

#[derive(Debug)]
pub struct Task {
    pub start_x: u32,
    pub start_y: u32,
    pub fin_x: u32,
    pub fin_y: u32,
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
}
