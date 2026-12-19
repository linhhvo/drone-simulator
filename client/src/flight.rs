use std::time::Duration;

use common::{
    logic::{DroneStatus, Task},
    message::{MsgType, ProtocolMessage},
    payload::{PosPayload, SttPayload, TskPayload, UsrReply},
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

        // Keep reporting the destination until the server confirms completion.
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

async fn next_message(
    events: &mut Receiver<NetworkEvent>,
) -> Result<ProtocolMessage, SessionError> {
    match events.recv().await {
        Some(NetworkEvent::Message(msg)) => Ok(msg),
        Some(NetworkEvent::Disconnected(reason)) => Err(reason),
        None => Err(SessionError::Fatal("Network task stopped".into())),
    }
}

pub async fn register(
    username: &str,
    commands: &UnboundedSender<Command>,
    events: &mut Receiver<NetworkEvent>,
) -> Result<u32, SessionError> {
    commands
        .send((MsgType::Usr, username.to_owned()))
        .map_err(|e| SessionError::Retryable(e.to_string()))?;
    loop {
        let msg = next_message(events).await?;
        match msg.message_type {
            MsgType::Usr => {
                let reply = msg
                    .payload
                    .parse::<UsrReply>()
                    .map_err(|_| SessionError::Fatal("Invalid registration reply".into()))?;
                if reply.username != username.trim() || reply.drone_id == 0 {
                    return Err(SessionError::Fatal(
                        "Unexpected registration identity".into(),
                    ));
                }
                let drone_id = reply.drone_id;
                info!(%username, drone_id, "Registered, waiting for task");
                return Ok(drone_id);
            }
            MsgType::Err => {
                return Err(SessionError::Fatal(format!(
                    "Registration failed: {}",
                    msg.payload
                )));
            }
            _ => continue,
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
            event = next_message(&mut events) => {
                let msg = event?;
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
