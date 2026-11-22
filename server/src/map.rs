use common::{
    logic::{EDGE_MARGIN, MIN_OBSTACLE_DISTANCE},
    message::{MsgType, ProtocolMessage},
    payload::{MapPayload, SttPayload},
};
use rand::random_range;
use tokio::sync::mpsc::Sender;

use crate::{
    drone::Drone,
    helper::drone_snapshot,
    protocol::send_msg,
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

/// the distance threshold for task completion is 0.5 from the finish coordinates
/// so add a buffer area on top of the obstacle radius
pub const FINISH_CLEARANCE: f32 = MIN_OBSTACLE_DISTANCE + 1.0;

/// Minimum distance between a finish point and any drone's current position on the map.
pub const DRONE_CLEARANCE: f32 = 3.0;

const MAX_ATTEMPTS: u32 = 100;

impl Map {
    pub fn new(h: f32, w: f32) -> Map {
        let mut i = 0;
        let mut obstacles: Vec<Obstacle> = Vec::new();
        while i < 5 {
            obstacles.push(Obstacle {
                x: random_range(EDGE_MARGIN..w - EDGE_MARGIN),
                y: random_range(EDGE_MARGIN..h - EDGE_MARGIN),
            });
            i += 1;
        }

        Map {
            height: h,
            width: w,
            obstacles,
            drones: Vec::new(),
        }
    }

    pub fn add_obstacle(&mut self, x: f32, y: f32) {
        self.obstacles.push(Obstacle { x, y });
    }

    pub fn add_drone(&mut self, drone: Drone) {
        self.drones.push(drone);
    }

    /// True if (x, y) is at least `clearance` away from every obstacle
    pub fn is_free(&self, x: f32, y: f32, clearance: f32) -> bool {
        self.obstacles.iter().all(|o| {
            let (dx, dy) = (x - o.x, y - o.y);
            dx * dx + dy * dy >= clearance * clearance
        })
    }

    /// Pick a random position inside the map that is clear of all obstacles and of every spawn drones.
    /// Returns None if no free spot is found within a bounded number of attempts
    pub fn random_free_position(
        &self,
        obstacle_clearance: f32,
        avoid: &[(f32, f32)],
        avoid_clearance: f32,
    ) -> Option<(f32, f32)> {
        (0..MAX_ATTEMPTS).find_map(|_| {
            let x = random_range(EDGE_MARGIN..self.width - EDGE_MARGIN);
            let y = random_range(EDGE_MARGIN..self.height - EDGE_MARGIN);

            let clear_of_drones = avoid.iter().all(|&(dx, dy)| {
                let (ex, ey) = (x - dx, y - dy);
                ex * ex + ey * ey >= avoid_clearance * avoid_clearance
            });

            (self.is_free(x, y, obstacle_clearance) && clear_of_drones).then_some((x, y))
        })
    }
}

pub async fn initialize_map(
    tx: &Sender<ProtocolMessage>,
    state: &SharedState,
) -> Result<(), String> {
    let (msg_payload, obstacles) = {
        let map = state.map.lock_or_recover();
        (
            MapPayload {
                height: map.height,
                width: map.width,
                obstacle_count: map.obstacles.len() as u32,
            }
            .to_string(),
            map.obstacles.clone(),
        )
    };
    send_msg(MsgType::Map, tx, None, &msg_payload, state).await?;

    for o in obstacles {
        send_msg(MsgType::Obs, tx, None, &format!("{} {}", o.x, o.y), state).await?;
    }

    Ok(())
}

/// send a newly registered client the position and status of existing connected drones
pub async fn send_drone_snapshot(
    tx: &Sender<ProtocolMessage>,
    state: &SharedState,
    client_id: u64,
) -> Result<(), String> {
    for (pos, status) in drone_snapshot(state, client_id) {
        let stt = SttPayload {
            drone_id: pos.drone_id,
            status,
        };
        send_msg(MsgType::Pos, tx, None, &pos.to_string(), state).await?;
        send_msg(MsgType::Stt, tx, None, &stt.to_string(), state).await?;
    }
    Ok(())
}
