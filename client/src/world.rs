use std::{
    collections::{HashMap, HashSet},
    f32::consts::{FRAC_PI_2, PI, TAU},
    fmt::Display,
    str::FromStr,
};

use common::{
    logic::{
        DroneStatus, EDGE_MARGIN, FINISH_THRESHOLD, MAX_DRONE_SPEED, MIN_OBSTACLE_DISTANCE, Task,
    },
    message::MsgType,
    payload::{MapPayload, MsgPayload, ObsPayload, PosPayload, SttPayload, TskPayload, UsrReply},
};
use tracing::warn;

use crate::{chat_panel::ChatState, input::input_direction, network::NetworkEvent};

/// keep speed below the server's limit so that rounding in the
/// velocity we report can never trip the server-side speed check.
const DRONE_SPEED: f32 = 0.8 * MAX_DRONE_SPEED;
pub const DRONE_DRAW_RADIUS: f32 = 0.5;
/// Upper bound on the simulation step so a frame hiccup cannot teleport the drone through things.
const MAX_FRAME_DT: f32 = 0.1;
/// Within this distance of the finish the drone counts as arrived and snaps onto it.
const ARRIVAL_RADIUS: f32 = 0.9 * FINISH_THRESHOLD;
/// Stop extrapolating if no POS has arrived for this long (packet loss, silent drone).
const EXTRAPOLATION_LIMIT: f32 = 0.25;
/// Time constant (seconds) over which the visual error of a remote drone fades after a POS correction.
const SMOOTHING_TAU: f32 = 0.1;
/// A correction larger than this (map units) is a teleport rather than jitter, so it is shown immediately.
const SNAP_DISTANCE: f32 = 5.0;
/// Below this speed (map units/s) a drone keeps its previous heading.
const MIN_HEADING_SPEED: f32 = 0.5;
/// Time constant (seconds) of the turn animation.
const TURN_TAU: f32 = 0.08;
/// Heading of a freshly spawned drone: pointing up the screen.
const INITIAL_HEADING: f32 = FRAC_PI_2;

#[derive(Debug, Clone)]
pub struct DroneState {
    pub x: f32,
    pub y: f32,
    pub vx: f32,
    pub vy: f32,
    pub status: DroneStatus,
    pub current_task: Option<Task>,
    pub since_update: f32, // seconds since the last POS for this drone
    offset_x: f32,
    offset_y: f32,
    pub heading: f32,
}

impl DroneState {
    pub fn new(task: Task) -> DroneState {
        DroneState {
            x: task.start_x,
            y: task.start_y,
            vx: 0.0,
            vy: 0.0,
            status: DroneStatus::Started,
            current_task: Some(task),
            since_update: 0.0,
            offset_x: 0.0,
            offset_y: 0.0,
            heading: INITIAL_HEADING,
        }
    }

    /// drones from other clients
    fn observed(p: &PosPayload) -> DroneState {
        DroneState {
            x: p.x,
            y: p.y,
            vx: p.vx,
            vy: p.vy,
            status: DroneStatus::Started,
            current_task: None,
            since_update: 0.0,
            offset_x: 0.0,
            offset_y: 0.0,
            heading: INITIAL_HEADING,
        }
    }

    /// Position to draw at: the true position plus the fading correction.
    pub fn draw_pos(&self) -> (f32, f32) {
        (self.x + self.offset_x, self.y + self.offset_y)
    }

    /// Ease the heading towards the direction of travel by the shortest arc.
    fn turn_towards_velocity(&mut self, dt: f32) {
        if self.vx.hypot(self.vy) < MIN_HEADING_SPEED {
            return;
        }
        let target = self.vy.atan2(self.vx);
        let mut diff = wrap_angle(target - self.heading);

        // Velocity is more than 90° off the nose: aim the tail at it instead.
        if diff.abs() > (FRAC_PI_2) {
            diff = wrap_angle(diff + PI);
        }

        self.heading = wrap_angle(self.heading + diff * (1.0 - (-dt / TURN_TAU).exp()));
    }
}

/// Wrap an angle into [-π, π).
fn wrap_angle(a: f32) -> f32 {
    (a + PI).rem_euclid(TAU) - PI
}

#[derive(Default)]
pub struct World {
    pub map_w: f32,
    pub map_h: f32,
    pub obstacles: Vec<(f32, f32)>,
    pub drone_id: Option<u32>,            // this client's drone
    pub drones: HashMap<u32, DroneState>, // drone_id -> DroneState
    pub status_line: String,
    pub chat: ChatState,
    /// Drones that have disconnected. Drone ids are never reused by the server, so remembering
    /// them stops a late (UDP) POS from resurrecting a drone that already left.
    departed: HashSet<u32>,
}

impl World {
    /// True once a usable MAP message has been received.
    pub fn has_map(&self) -> bool {
        self.map_w >= 2.0 * EDGE_MARGIN && self.map_h >= 2.0 * EDGE_MARGIN
    }

    /// parse a network event (i.e. protocol message sent from server) to world state
    pub fn to_state(&mut self, event: NetworkEvent) -> Result<(), ()> {
        match event {
            NetworkEvent::Message(m) => {
                self.apply_message(m.message_type, &m.payload);
                Ok(())
            }
            NetworkEvent::Disconnected(reason) => {
                self.status_line = format!("disconnected: {reason}");
                Err(())
            }
        }
    }

    fn apply_message(&mut self, msg_type: MsgType, payload: &str) {
        match msg_type {
            MsgType::Map => {
                if let Some(p) = parse_payload::<MapPayload>("MAP", payload) {
                    self.on_map(p);
                }
            }
            MsgType::Obs => {
                if let Some(p) = parse_payload::<ObsPayload>("OBS", payload) {
                    self.obstacles.push((p.x, p.y));
                }
            }
            MsgType::Usr => {
                if let Some(p) = parse_payload::<UsrReply>("USR", payload) {
                    self.on_usr(p);
                }
            }
            MsgType::Pos => {
                if let Some(p) = parse_payload::<PosPayload>("POS", payload) {
                    self.on_pos(p);
                }
            }
            MsgType::Stt => {
                if let Some(p) = parse_payload::<SttPayload>("STT", payload) {
                    self.on_stt(p);
                }
            }
            MsgType::Tsk => {
                if let Some(p) = parse_payload::<TskPayload>("TSK", payload) {
                    self.on_tsk(p);
                }
            }
            MsgType::Msg => match parse_payload::<MsgPayload>("MSG", payload) {
                Some(m) => self.chat.push(m),
                None => warn!("invalid MSG payload: {payload:?}"),
            },
            MsgType::Err => self.status_line = payload.to_string(),
            _ => {}
        }
    }

    fn on_map(&mut self, p: MapPayload) {
        if p.width < 2.0 * EDGE_MARGIN || p.height < 2.0 * EDGE_MARGIN {
            warn!("ignoring MAP with unusable size {}x{}", p.width, p.height);
            return;
        }
        self.map_w = p.width;
        self.map_h = p.height;
        self.obstacles.clear();
    }

    fn on_usr(&mut self, p: UsrReply) {
        self.drone_id = Some(p.drone_id);
        self.status_line = format!("registered as {} (drone #{})", p.username, p.drone_id);
    }

    fn on_pos(&mut self, p: PosPayload) {
        if self.departed.contains(&p.drone_id) {
            return;
        }

        let drone = self
            .drones
            .entry(p.drone_id)
            .or_insert_with(|| DroneState::observed(&p));

        let (old_x, old_y) = (drone.x, drone.y);
        drone.x = p.x;
        drone.y = p.y;
        drone.vx = p.vx;
        drone.vy = p.vy;
        drone.since_update = 0.0;

        // Keep the drawn position where it was; the difference fades out over a few frames.
        drone.offset_x += old_x - p.x;
        drone.offset_y += old_y - p.y;
        if drone.offset_x.hypot(drone.offset_y) > SNAP_DISTANCE {
            drone.offset_x = 0.0;
            drone.offset_y = 0.0;
        }
    }

    fn on_stt(&mut self, p: SttPayload) {
        let is_own = Some(p.drone_id) == self.drone_id;

        match p.status {
            DroneStatus::Disconnected => {
                self.drones.remove(&p.drone_id);
                self.departed.insert(p.drone_id);
            }
            status => {
                if let Some(d) = self.drones.get_mut(&p.drone_id) {
                    d.status = status;
                    if status == DroneStatus::Completed {
                        // The drone stays on the map where it finished
                        d.current_task = None;
                        d.vx = 0.0;
                        d.vy = 0.0;
                    }
                }
            }
        }

        if is_own && p.status == DroneStatus::Completed {
            self.status_line = "task completed, waiting for the next task".to_string();
        }
    }

    fn on_tsk(&mut self, p: TskPayload) {
        // only process TSK for my own drone; ignore tasks for other drones
        if Some(p.drone_id) != self.drone_id {
            return;
        }
        self.status_line = format!(
            "new task: deliver to ({:.1}, {:.1})",
            p.task.fin_x, p.task.fin_y
        );
        self.drones.insert(p.drone_id, DroneState::new(p.task));
    }

    fn extrapolate_remote_drones(&mut self, dt: f32) {
        if !self.has_map() {
            return;
        }
        let (w, h, own) = (self.map_w, self.map_h, self.drone_id);
        let decay = (-dt / SMOOTHING_TAU).exp();
        for (&id, d) in self.drones.iter_mut() {
            if Some(id) == own {
                continue;
            }
            d.offset_x *= decay;
            d.offset_y *= decay;
            d.since_update += dt;
            if d.since_update <= EXTRAPOLATION_LIMIT {
                d.x = (d.x + d.vx * dt).clamp(EDGE_MARGIN, w - EDGE_MARGIN);
                d.y = (d.y + d.vy * dt).clamp(EDGE_MARGIN, h - EDGE_MARGIN);
            }
        }
    }

    /// Advance the player's drone by `dt` seconds according to the keyboard input.
    /// Does nothing while the drone has no task.
    pub fn update(&mut self, dt: f32) {
        let dt = dt.clamp(0.0, MAX_FRAME_DT);
        self.extrapolate_remote_drones(dt);
        for drone in self.drones.values_mut() {
            drone.turn_towards_velocity(dt);
        }
        if !self.has_map() {
            return;
        }
        let Some(id) = self.drone_id else { return };
        let Some(drone) = self.drones.get(&id) else {
            return;
        };
        let Some(task) = drone.current_task else {
            return;
        };

        let (from_x, from_y) = (drone.x, drone.y);
        let (dir_x, dir_y) = if self.chat.is_focused() {
            (0.0, 0.0)
        } else {
            input_direction()
        };
        let mut vx = dir_x * DRONE_SPEED;
        let mut vy = dir_y * DRONE_SPEED;
        let (mut x, mut y) = (from_x, from_y);

        // Axes are resolved separately so the drone slides along an obstacle instead of sticking.
        if vx != 0.0 {
            let nx = (x + vx * dt).clamp(EDGE_MARGIN, self.map_w - EDGE_MARGIN);
            if self.is_blocked(x, y, nx, y) {
                vx = 0.0;
            } else {
                x = nx;
            }
        }
        if vy != 0.0 {
            let ny = (y + vy * dt).clamp(EDGE_MARGIN, self.map_h - EDGE_MARGIN);
            if self.is_blocked(x, y, x, ny) {
                vy = 0.0;
            } else {
                y = ny;
            }
        }

        // The server only checks arrival on the POS updates it receives. If this frame's movement
        // passed through the finish area, snap onto the finish point and stay there, so the next
        // POS is guaranteed to be accepted as completing the task.
        let fin = (task.fin_x, task.fin_y);
        if segment_point_distance((from_x, from_y), (x, y), fin) <= ARRIVAL_RADIUS {
            x = task.fin_x;
            y = task.fin_y;
            vx = 0.0;
            vy = 0.0;
        }

        if let Some(d) = self.drones.get_mut(&id) {
            d.x = x;
            d.y = y;
            d.vx = vx;
            d.vy = vy;
        }
    }

    /// True if moving from (x0, y0) to (x1, y1) would take the drone into an obstacle.
    /// A move that does not get closer to an obstacle is always allowed, so a drone that
    /// spawns overlapping an obstacle can still fly out of it.
    fn is_blocked(&self, x0: f32, y0: f32, x1: f32, y1: f32) -> bool {
        self.obstacles.iter().any(|&(ox, oy)| {
            let before = (x0 - ox).hypot(y0 - oy);
            let after = (x1 - ox).hypot(y1 - oy);
            after < MIN_OBSTACLE_DISTANCE && after < before
        })
    }

    /// Current state of the player's drone as a POS payload, if it has a task to fly.
    pub fn pos_payload(&self) -> Option<PosPayload> {
        let drone_id = self.drone_id?;
        let drone = self.drones.get(&drone_id)?;
        drone.current_task.is_some().then_some(PosPayload {
            drone_id,
            x: drone.x,
            y: drone.y,
            vx: drone.vx,
            vy: drone.vy,
        })
    }
}

/// Parse a message payload, logging and discarding it if it is malformed.
fn parse_payload<T>(kind: &str, payload: &str) -> Option<T>
where
    T: FromStr,
    T::Err: Display,
{
    match payload.parse::<T>() {
        Ok(p) => Some(p),
        Err(e) => {
            warn!("invalid {kind} payload: {e}");
            None
        }
    }
}

/// Shortest distance from point `p` to the segment `a`-`b`.
fn segment_point_distance(a: (f32, f32), b: (f32, f32), p: (f32, f32)) -> f32 {
    let (abx, aby) = (b.0 - a.0, b.1 - a.1);
    let len_sq = abx * abx + aby * aby;
    let t = if len_sq > f32::EPSILON {
        (((p.0 - a.0) * abx + (p.1 - a.1) * aby) / len_sq).clamp(0.0, 1.0)
    } else {
        0.0
    };
    (a.0 + t * abx - p.0).hypot(a.1 + t * aby - p.1)
}
