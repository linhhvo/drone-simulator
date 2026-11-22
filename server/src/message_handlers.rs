use std::collections::HashMap;

use common::{
    logic::{DroneStatus, Task},
    message::{MsgType, ProtocolMessage},
    payload::{CHAT_CHANNEL, PosPayload, SttPayload, TskPayload, UsrReply},
};
use tokio::sync::mpsc::{Sender, error::TrySendError};
use tracing::{debug, warn};

use crate::{
    coordinator_client::{get_coordinator_client_id, get_coordinator_client_tx},
    helper::{broadcast_pos_groups, disconnect_client, update_drone_position},
    map::{DRONE_CLEARANCE, FINISH_CLEARANCE},
    protocol::{broadcast_msg, send_msg},
    shared_state::{LockExt, SharedState},
    validators::validate_username,
};

pub async fn handle_tst(
    tx: &Sender<ProtocolMessage>,
    parsed_msg: ProtocolMessage,
) -> Result<(), String> {
    if let Err(e) = tx.send(parsed_msg).await {
        warn!("failed to echo TST message: {:?}", e);
        return Err(e.to_string());
    }
    Ok(())
}

pub async fn handle_met(
    state: &SharedState,
    parsed_msg: ProtocolMessage,
    tx: &Sender<ProtocolMessage>,
) -> Result<(), String> {
    let metrics_json = state
        .metrics
        .lock_or_recover()
        .to_string()
        .map_err(|e| e.to_string())?;
    return send_msg(
        MsgType::Met,
        tx,
        Some(parsed_msg.id),
        metrics_json.as_str(),
        state,
    )
    .await;
}
/// Send an ERR response to the client if an username payload is missing or if the username is already taken
/// Register user if username is valid and send a message to coordinator client to notify of a new idle drone
pub async fn handle_usr(
    state: &SharedState,
    parsed_msg: ProtocolMessage,
    tx: &Sender<ProtocolMessage>,
    client_id: u64,
) -> Result<(), String> {
    if parsed_msg.payload.is_empty() {
        state.metrics.lock_or_recover().add_error_event();
        return send_msg(
            MsgType::Err,
            tx,
            Some(parsed_msg.id),
            "missing username payload",
            state,
        )
        .await;
    }

    let result = validate_username(state, client_id, parsed_msg.payload.clone());

    match result {
        Ok(drone_id) => {
            let token = state
                .clients
                .lock_or_recover()
                .get(&client_id)
                .map(|c| c.udp_token)
                .unwrap_or(0);
            let payload = UsrReply {
                username: parsed_msg.payload,
                drone_id: drone_id.unwrap_or(0),
                udp_token: token,
            }
            .to_string();
            send_msg(MsgType::Usr, tx, Some(parsed_msg.id), &payload, state).await?;

            // check coordinator exists and send drone status to it
            if let Some(cc_tx) = get_coordinator_client_tx(state)
                && let Some(d) = drone_id
            {
                let payload = SttPayload {
                    drone_id: d,
                    status: DroneStatus::Idle,
                }
                .to_string();
                if let Err(e) = send_msg(MsgType::Stt, &cc_tx, None, &payload, state).await {
                    warn!("failed to send drone status to task coordinator: {e:?}");
                }
            }
        }
        Err("already registered") => {
            send_msg(
                MsgType::Err,
                tx,
                Some(parsed_msg.id),
                "this client has already been registered",
                state,
            )
            .await?
        }
        Err(e) => {
            state.metrics.lock_or_recover().add_error_event();
            send_msg(MsgType::Err, tx, Some(parsed_msg.id), e, state)
                .await
                .ok();
            return Err(e.to_string());
        }
    }

    Ok(())
}

pub async fn handle_msg(
    state: &SharedState,
    parsed_msg: ProtocolMessage,
    tx: &Sender<ProtocolMessage>,
    client_id: u64,
) -> Result<(), String> {
    // extract channel and content from payload
    let parts: Vec<&str> = parsed_msg.payload.splitn(2, ' ').collect();
    // if can't extract both channel and chat content from the payload, send ERR message to client
    if parts.len() < 2 {
        state.metrics.lock_or_recover().add_error_event();
        warn!("missing information in payload");
        return send_msg(MsgType::Err, tx, Some(parsed_msg.id), "missing information in payload -- payload format should be <channel_name> <chat_content>", state).await;
    }

    let channel = parts[0];
    let content = parts[1];

    let sender = state
        .clients
        .lock_or_recover()
        .get(&client_id)
        .and_then(|c| c.username());
    let Some(sender) = sender else {
        return send_msg(
            MsgType::Err,
            tx,
            Some(parsed_msg.id),
            "user is not registered for this client",
            state,
        )
        .await;
    };

    if let Err(e) = broadcast_msg(
        state,
        channel,
        None,
        MsgType::Msg,
        format!("{sender} {channel} {content}"),
    ) {
        state.metrics.lock_or_recover().add_error_event();
        return send_msg(MsgType::Err, tx, Some(parsed_msg.id), e, state).await;
    }
    Ok(())
}

pub async fn handle_tsk(
    state: &SharedState,
    parsed_msg: ProtocolMessage,
    tx: &Sender<ProtocolMessage>,
    client_id: u64,
) -> Result<(), String> {
    // verify that task assignment message comes from coordinator client
    match get_coordinator_client_id(state) {
        Some(id) if id != client_id => {
            return send_msg(
                MsgType::Err,
                tx,
                Some(parsed_msg.id),
                "this client is not registered as a task coordinator",
                state,
            )
            .await;
        }
        None => {
            return send_msg(
                MsgType::Err,
                tx,
                Some(parsed_msg.id),
                "no coordinator client registered",
                state,
            )
            .await;
        }
        Some(_) => {}
    };

    // get drone_id from message payload
    let Ok(target_drone_id) = parsed_msg.payload.trim().parse::<u32>() else {
        return send_msg(
            MsgType::Err,
            tx,
            Some(parsed_msg.id),
            "invalid drone ID",
            state,
        )
        .await;
    };

    // Snapshot of where every drone currently is (including the target drone).
    let avoid_positions: Vec<(f32, f32)> = state
        .clients
        .lock_or_recover()
        .values()
        .filter_map(|c| c.drone)
        .flat_map(|d| std::iter::once((d.x, d.y)).chain(d.current_task.map(|t| (t.fin_x, t.fin_y))))
        .collect();

    let finish = state.map.lock_or_recover().random_free_position(
        FINISH_CLEARANCE,
        &avoid_positions,
        DRONE_CLEARANCE,
    );

    let Some((fin_x, fin_y)) = finish else {
        return send_msg(
            MsgType::Err,
            tx,
            Some(parsed_msg.id),
            "could not find a free finish position",
            state,
        )
        .await;
    };

    // Find the target drone's client, build a task starting at that drone's
    // current position, and assign it, all under a single lock.
    let assigned = {
        let mut clients = state.clients.lock_or_recover();
        let target_client = clients
            .values_mut()
            .find(|c| c.drone.is_some_and(|d| d.drone_id == target_drone_id));
        match target_client {
            None => Err("no client found for this drone id"),
            Some(c) => {
                let (x, y) = c.drone.map(|d| (d.x, d.y)).unwrap_or((1.0, 1.0));
                let task = Task::new(x, y, fin_x, fin_y);
                c.assign_task(task).map(|()| (c.tx(), task))
            }
        }
    };

    let (target_tx, new_task) = match assigned {
        Ok(result) => result,
        Err(e) => return send_msg(MsgType::Err, tx, Some(parsed_msg.id), e, state).await,
    };

    let new_payload = TskPayload {
        drone_id: target_drone_id,
        task: new_task,
    };

    if let Err(e) = send_msg(
        MsgType::Tsk,
        &target_tx,
        None,
        &new_payload.to_string(),
        state,
    )
    .await
    {
        return send_msg(MsgType::Err, tx, Some(parsed_msg.id), &e, state).await;
    }

    broadcast_msg(
        state,
        CHAT_CHANNEL,
        None,
        MsgType::Stt,
        SttPayload {
            drone_id: target_drone_id,
            status: DroneStatus::Started,
        }
        .to_string(),
    )
    .ok();
    broadcast_msg(
        state,
        CHAT_CHANNEL,
        None,
        MsgType::Pos,
        PosPayload {
            drone_id: target_drone_id,
            x: new_task.start_x,
            y: new_task.start_y,
            vx: 0.0,
            vy: 0.0,
        }
        .to_string(),
    )
    .ok();

    // if can't echo message back to coordinator client, disconnect from coordinator client
    if let Err(e) = tx.send(parsed_msg).await {
        warn!("failed to echo TSK message: {:?}", e);
        return Err(e.to_string());
    }

    Ok(())
}

pub async fn handle_lst(
    state: &SharedState,
    parsed_msg: ProtocolMessage,
    tx: &Sender<ProtocolMessage>,
) -> Result<(), String> {
    let mut drones: HashMap<u32, DroneStatus> = HashMap::new();
    for client in state.clients.lock_or_recover().values() {
        if let Some(d) = client.drone {
            drones.insert(d.drone_id, d.status);
        }
    }

    if let Ok(s) = serde_json::to_string(&drones) {
        send_msg(MsgType::Lst, tx, Some(parsed_msg.id), &s, state).await?;
    } else {
        send_msg(
            MsgType::Err,
            tx,
            Some(parsed_msg.id),
            "failed to deserialize drone list",
            state,
        )
        .await?;
    }

    Ok(())
}

pub async fn handle_pos(
    state: &SharedState,
    parsed_msg: ProtocolMessage,
    tx: Option<&Sender<ProtocolMessage>>,
    client_id: u64,
) -> Result<(), String> {
    let (pos_payload, status) = match update_drone_position(state, client_id, &parsed_msg.payload) {
        Ok((p, s)) => (p, s),
        Err(e) if e == "no task assigned" => {
            debug!("no task assigned for this client");
            return Ok(());
        }
        Err(e) => {
            if let Some(t) = tx {
                return send_msg(MsgType::Err, t, Some(parsed_msg.id), &e, state).await;
            } else {
                return Err(e.to_string());
            }
        }
    };

    // broadcast updated position via either UDP or TCP
    let (udp_seq, udp_clients, tcp_clients) = broadcast_pos_groups(state, client_id);

    let payload =
        ProtocolMessage::new(MsgType::Pos, udp_seq, pos_payload.to_string()).map_err(|e| {
            warn!("failed to build POS broadcast: {e}");
            "failed to build message"
        })?;

    // UDP
    if let Some(udp_socket) = state.udp_socket.get() {
        let bytes = payload.to_bytes();
        for addr in udp_clients {
            if let Err(e) = udp_socket.try_send_to(&bytes, addr) {
                debug!("udp broadcast to {addr} failed: {e}");
            }
        }
    }

    // TCP fallback
    let mut dropped = 0;
    let mut unresponsive: Vec<u64> = Vec::new();

    for (id, c_tx) in tcp_clients {
        match c_tx.try_send(payload.clone()) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                warn!("client {id}'s channel is full, dropping POS");
                dropped += 1;
            }
            Err(TrySendError::Closed(_)) => unresponsive.push(id),
        }
    }

    if dropped > 0 {
        let mut metrics = state.metrics.lock_or_recover();
        for _ in 0..dropped {
            metrics.add_error_event();
        }
    }
    for id in unresponsive {
        disconnect_client(state, id);
    }

    if status == DroneStatus::Completed {
        broadcast_msg(
            state,
            CHAT_CHANNEL,
            None,
            MsgType::Stt,
            SttPayload {
                drone_id: pos_payload.drone_id,
                status: DroneStatus::Completed,
            }
            .to_string(),
        )
        .ok();
    }
    Ok(())
}

// pub async fn handle_inf(state: &SharedState, parsed_msg: ProtocolMessage) -> Result<(), String> {
//     let clients = state.clients.lock_or_recover();
//     let drone = clients
//         .values()
//         .find(|c| c.drone.unwrap().drone_id.to_string() == parsed_msg.payload)
//         .unwrap()
//         .drone;
//
//     debug!("{:?}", drone.unwrap());
//     Ok(())
// }
