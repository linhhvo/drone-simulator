use std::collections::HashMap;

use common::{
    logic::DroneStatus,
    message::MsgType,
    payload::{MapPayload, ObsPayload, PosPayload, SttPayload, TskPayload, UsrReply},
};
use tracing::warn;

use crate::{network::NetworkEvent, render::DroneState};

#[derive(Default)]
pub struct World {
    map_w: f32,
    map_h: f32,
    obstacles: Vec<(f32, f32)>,
    drone_id: Option<u32>,            // this client's drone
    drones: HashMap<u32, DroneState>, // drone_id -> DroneState
    status_line: String,
}

impl World {
    pub fn to_state(&mut self, event: NetworkEvent) {
        match event {
            NetworkEvent::Message(m) => match m.message_type {
                MsgType::Map => match m.payload.parse::<MapPayload>() {
                    Ok(p) => {
                        self.map_h = p.height;
                        self.map_w = p.width;
                        self.obstacles.clear();
                    }
                    Err(e) => warn!("invalid MAP payload: {e}"),
                },
                MsgType::Obs => match m.payload.parse::<ObsPayload>() {
                    Ok(p) => self.obstacles.push((p.x, p.y)),
                    Err(e) => warn!("invalid OBS payload: {e}"),
                },
                MsgType::Usr => match m.payload.parse::<UsrReply>() {
                    Ok(p) => {
                        self.drone_id = Some(p.drone_id);
                    }
                    Err(e) => warn!("invalid USR reply: {e}"),
                },
                MsgType::Pos => match m.payload.parse::<PosPayload>() {
                    Ok(p) => {
                        if let Some(d) = self.drones.get_mut(&p.drone_id) {
                            d.x = p.x;
                            d.y = p.y;
                            d.vx = p.vx;
                            d.vy = p.vy;
                        }
                    }
                    Err(e) => warn!("invalid POS payload: {e}"),
                },
                MsgType::Stt => match m.payload.parse::<SttPayload>() {
                    Ok(p) => {
                        if let Some(d) = self.drones.get_mut(&p.drone_id) {
                            d.status = p.status;
                            if p.status == DroneStatus::Completed
                                || p.status == DroneStatus::Disconnected
                            {
                                self.drones.remove(&p.drone_id);
                            }
                        }
                    }
                    Err(e) => warn!("invalid STT payload: {e}"),
                },
                MsgType::Tsk => match m.payload.parse::<TskPayload>() {
                    Ok(p) => {
                        if let Some(my_drone_id) = self.drone_id
                            && p.drone_id == my_drone_id
                        {
                            self.drones.insert(p.drone_id, DroneState::new(p.task));
                        }
                    }
                    Err(e) => warn!("invalid TSK payload: {e}"),
                },
                MsgType::Err => self.status_line = m.payload,
                _ => {}
            },
            NetworkEvent::Disconnected(reason) => {
                self.status_line = format!("disconnected: {reason}")
            }
        }
    }

    pub fn update(&mut self, dt: f32) {
        if let Some(my_drone_id) = self.drone_id
            && self
                .drones
                .get(&my_drone_id)
                .is_some_and(|d| d.current_task.is_none())
        {
            return;
        }
    }

    pub fn pos_payload(&self) -> Option<PosPayload> {
        let Some(drone_id) = self.drone_id else {
            return None;
        };
        let Some(drone) = self.drones.get(&drone_id) else {
            return None;
        };
        if drone.current_task.is_some() {
            Some(PosPayload {
                drone_id,
                x: drone.x,
                y: drone.y,
                vx: drone.vx,
                vy: drone.vy,
            })
        } else {
            None
        }
    }
}
