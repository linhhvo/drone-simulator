use std::{collections::HashMap, sync::atomic::Ordering::Relaxed};

use common::{
    COORD_USERNAME, SUPERVISOR_USERNAME,
    logic::{DroneStatus, MAX_COORDINATE, MIN_COORDINATE, Task},
    message::{MsgType, ProtocolMessage},
    payload::{PosPayload, TskPayload, UsrReply},
};
use rand::random_range;
use tokio::sync::mpsc::Sender;

use crate::{
    helpers::{PositionSource, route_position, route_status, update_drone_position},
    protocol::send_msg,
    shared_state::{LockExt, SharedState},
    validators::validate_username,
};

pub async fn handle_tst(
    tx: &Sender<ProtocolMessage>,
    parsed_msg: ProtocolMessage,
) -> Result<(), String> {
    tx.send(parsed_msg).await.map_err(|e| e.to_string())
}

pub async fn handle_met(
    state: &SharedState,
    parsed_msg: ProtocolMessage,
    tx: &Sender<ProtocolMessage>,
) -> Result<(), String> {
    let payload =
        serde_json::to_string(&*state.metrics.lock_or_recover()).map_err(|e| e.to_string())?;
    send_msg(MsgType::Met, tx, Some(parsed_msg.id), &payload, state).await
}

pub async fn handle_usr(
    state: &SharedState,
    parsed_msg: ProtocolMessage,
    tx: &Sender<ProtocolMessage>,
    client_id: u64,
) -> Result<(), String> {
    let username = parsed_msg.payload.trim();
    let slot = tx.reserve().await.map_err(|e| e.to_string())?;
    let mut clients = state.clients.lock_or_recover();
    if let Err(e) = validate_username(&clients, client_id, username) {
        state.metrics.lock_or_recover().add_error_event();
        slot.send(ProtocolMessage::new(MsgType::Err, parsed_msg.id, e)?);
        return Ok(());
    }
    let drone_id = (!matches!(username, COORD_USERNAME | SUPERVISOR_USERNAME))
        .then(|| state.next_drone_id.fetch_add(1, Relaxed));
    let client = clients.get_mut(&client_id).ok_or("client not found")?;
    let payload = UsrReply {
        username: username.into(),
        drone_id: drone_id.unwrap_or(0),
        udp_token: client.udp_token,
    };
    let reply = ProtocolMessage::new(MsgType::Usr, parsed_msg.id, payload.to_string())?;
    client.register_user(payload.username, drone_id);
    slot.send(reply);
    if let Some(id) = drone_id {
        route_status(&mut clients, id, DroneStatus::Idle, Some(username.into()));
    }
    Ok(())
}

fn assign(state: &SharedState, client_id: u64, payload: &str) -> Result<(), String> {
    let mut clients = state.clients.lock_or_recover();
    if clients.get(&client_id).and_then(|c| c.username()) != Some(COORD_USERNAME) {
        return Err("only the coordinator can assign tasks".into());
    }
    let drone_id = payload
        .trim()
        .parse::<u32>()
        .map_err(|_| "invalid drone ID")?;
    let (target, drone) = clients
        .values_mut()
        .find_map(|c| {
            let d = c.drone.filter(|d| d.drone_id == drone_id)?;
            Some((c, d))
        })
        .ok_or("no client found for this drone id")?;
    let task = Task::new(
        drone.x,
        drone.y,
        random_range(MIN_COORDINATE..MAX_COORDINATE),
        random_range(MIN_COORDINATE..MAX_COORDINATE),
    );
    let msg = ProtocolMessage::new(
        MsgType::Tsk,
        stdrandom::random_u32(),
        TskPayload { drone_id, task }.to_string(),
    )?;
    // Reserve delivery before changing state. Never await a writer under the fleet lock.
    let slot = target
        .tx()
        .try_reserve_owned()
        .map_err(|_| "drone unavailable")?;
    let seq = target.assign_task(task)?;
    slot.send(msg);
    route_status(&mut clients, drone_id, DroneStatus::Started, None);
    let initial = PosPayload {
        drone_id,
        x: drone.x,
        y: drone.y,
        vx: 0.0,
        vy: 0.0,
    };
    route_position(state, &mut clients, initial, seq);
    Ok(())
}

pub async fn handle_tsk(
    state: &SharedState,
    parsed_msg: ProtocolMessage,
    tx: &Sender<ProtocolMessage>,
    client_id: u64,
) -> Result<(), String> {
    if let Err(e) = assign(state, client_id, &parsed_msg.payload) {
        return send_msg(MsgType::Err, tx, Some(parsed_msg.id), &e, state).await;
    }
    tx.send(parsed_msg).await.map_err(|e| e.to_string())
}

pub async fn handle_lst(
    state: &SharedState,
    parsed_msg: ProtocolMessage,
    tx: &Sender<ProtocolMessage>,
    client_id: u64,
) -> Result<(), String> {
    // Queue the snapshot under the lock so newer status updates cannot overtake it.
    let slot = tx.reserve().await.map_err(|e| e.to_string())?;
    let clients = state.clients.lock_or_recover();
    let drones = clients
        .values()
        .filter_map(|c| Some((c.drone?, c.username()?)));
    let payload = match clients.get(&client_id).and_then(|c| c.username()) {
        Some(COORD_USERNAME | SUPERVISOR_USERNAME) => {
            let list: HashMap<_, _> = drones
                .map(|(d, name)| (d.drone_id, (name, d.status)))
                .collect();
            serde_json::to_string(&list)
        }
        _ => {
            let list: HashMap<_, _> = drones.map(|(d, _)| (d.drone_id, d.status)).collect();
            serde_json::to_string(&list)
        }
    }
    .map_err(|e| e.to_string())?;
    let reply = ProtocolMessage::new(MsgType::Lst, parsed_msg.id, payload)
        .or_else(|e| ProtocolMessage::new(MsgType::Err, parsed_msg.id, e))?;
    slot.send(reply);
    Ok(())
}

pub async fn handle_pos(
    state: &SharedState,
    parsed_msg: ProtocolMessage,
    tx: &Sender<ProtocolMessage>,
    client_id: u64,
) -> Result<(), String> {
    if let Err(e) = update_drone_position(state, PositionSource::Tcp(client_id), &parsed_msg) {
        return send_msg(MsgType::Err, tx, Some(parsed_msg.id), &e, state).await;
    }
    Ok(())
}
