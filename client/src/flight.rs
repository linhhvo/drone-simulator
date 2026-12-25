use std::time::Duration;

use common::{
    logic::{DroneStatus, Task},
    message::MsgType,
    payload::{PosPayload, SttPayload, TskPayload},
};
use tokio::{
    sync::mpsc::{Receiver, UnboundedSender},
    time::{Instant, MissedTickBehavior, interval},
};
use tracing::{debug, info, warn};

use crate::network::{Command, NetworkEvent, SessionError};

const DRONE_SPEED: f32 = 10.0;
const TELEMETRY_INTERVAL: Duration = Duration::from_millis(50);

struct Flight {
    task: Task,
    started: Instant,
}

impl Flight {
    fn position(&self, drone_id: u32) -> PosPayload {
        let task = self.task;
        let dx = task.fin_x - task.start_x;
        let dy = task.fin_y - task.start_y;
        let distance = dx.hypot(dy);
        let elapsed = self.started.elapsed().as_secs_f32();

        if DRONE_SPEED * elapsed >= distance {
            return PosPayload {
                drone_id,
                x: task.fin_x,
                y: task.fin_y,
                vx: 0.0,
                vy: 0.0,
            };
        }

        let vx = DRONE_SPEED * dx / distance;
        let vy = DRONE_SPEED * dy / distance;
        PosPayload {
            drone_id,
            x: task.start_x + vx * elapsed,
            y: task.start_y + vy * elapsed,
            vx,
            vy,
        }
    }
}

pub async fn run(
    drone_id: u32,
    commands: UnboundedSender<Command>,
    mut events: Receiver<NetworkEvent>,
) -> Result<(), SessionError> {
    let mut flight: Option<Flight> = None;
    let mut ticker = interval(TELEMETRY_INTERVAL);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            event = events.recv() => {
                let msg = match event {
                    Some(NetworkEvent::Message(msg)) => msg,
                    Some(NetworkEvent::Disconnected(reason)) => return Err(reason),
                    Some(NetworkEvent::Registered(_)) => return Err(SessionError::Fatal("Already registered".into())),
                    None => return Err(SessionError::Fatal("Network task stopped".into())),
                };
                match msg.message_type {
                    MsgType::Tsk => match msg.payload.parse::<TskPayload>() {
                        Ok(p) if p.drone_id == drone_id => {
                            info!(drone_id, task = ?p.task, "Task started");
                            flight = Some(Flight { task: p.task, started: Instant::now() });
                            ticker.reset();
                        }
                        Ok(_) => {}
                        Err(e) => warn!("Invalid task: {e}"),
                    },
                    MsgType::Stt => match msg.payload.parse::<SttPayload>() {
                        Ok(p) if p.drone_id == drone_id && p.status == DroneStatus::Completed => {
                            flight = None;
                            info!(drone_id, "Task completed, waiting for task");
                        }
                        Ok(_) => {}
                        Err(e) => warn!("Invalid status: {e}"),
                    },
                    MsgType::Err => warn!("Server error: {}", msg.payload),
                    _ => {}
                }
            }
            _ = ticker.tick(), if flight.is_some() => {
                let pos = flight.as_ref().unwrap().position(drone_id);
                debug!(%pos, "Reporting position");
                commands.send((MsgType::Pos, pos.to_string()))
                    .map_err(|e| SessionError::Retryable(e.to_string()))?;
            }
        }
    }
}
