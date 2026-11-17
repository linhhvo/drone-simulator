use rand::random_range;
use tokio::sync::mpsc::Sender;

use crate::{
    drone::Drone,
    protocol::{ProtocolMessage, send_msg},
    shared_state::{LockExt, SharedState},
};

#[derive(Clone, Debug, Copy)]
pub struct Obstacle {
    pub x: f32,
    pub y: f32,
}

pub struct Map {
    pub height: f32,
    pub width: f32,
    pub obstacles: Vec<Obstacle>,
    pub drones: Vec<Drone>,
}

impl Map {
    pub fn new(h: f32, w: f32) -> Map {
        let mut i = 0;
        let mut obstacles: Vec<Obstacle> = Vec::new();
        while i < 5 {
            obstacles.push(Obstacle {
                x: random_range(2.0..w),
                y: random_range(2.0..h),
            });
            i += 1;
        }

        Map {
            height: h,
            width: w,
            obstacles: obstacles,
            drones: Vec::new(),
        }
    }

    pub fn add_obstacle(&mut self, x: f32, y: f32) {
        self.obstacles.push(Obstacle { x, y });
    }

    pub fn add_drone(&mut self, drone: Drone) {
        self.drones.push(drone);
    }
}

pub async fn initialize_map(
    tx: &Sender<ProtocolMessage>,
    state: &SharedState,
) -> Result<(), String> {
    let (msg_payload, obstacles) = {
        let map = state.map.lock_or_recover();
        (
            format!("{} {} {}", map.height, map.width, map.obstacles.len()),
            map.obstacles.clone(),
        )
    };
    send_msg("MAP", tx, None, &msg_payload, state).await?;

    for o in obstacles {
        send_msg("OBS", tx, None, &format!("{} {}", o.x, o.y), state).await?;
    }

    Ok(())
}
