use std::{collections::HashMap, net::SocketAddr, time::Instant};

use common::{
    COORD_USERNAME, SUPERVISOR_USERNAME,
    logic::DroneStatus,
    message::{MsgType, ProtocolMessage, UDP_ENDPOINT_TIMEOUT, is_newer},
    payload::{PosPayload, SttPayload},
};

use crate::{
    client::Client,
    shared_state::{LockExt, SharedState},
    validators::{validate_move_position, validate_velocity},
};

type Clients = HashMap<u64, Client>;

/// Hold the lock through the status change and notification to preserve their order.
pub fn route_status(
    clients: &mut Clients,
    drone_id: u32,
    status: DroneStatus,
    username: Option<String>,
) {
    let payload = SttPayload {
        drone_id,
        status,
        username,
    }
    .to_string();
    for client in clients.values_mut() {
        let monitor = client.username() == Some(SUPERVISOR_USERNAME);
        if monitor && status == DroneStatus::Disconnected {
            client.clear_position(drone_id);
        }
        let assigned = matches!(status, DroneStatus::Started | DroneStatus::Completed)
            && client.drone.is_some_and(|d| d.drone_id == drone_id);
        if monitor || assigned || client.username() == Some(COORD_USERNAME) {
            let msg = ProtocolMessage::new(MsgType::Stt, client.next_msg_id(), &payload);
            if !msg.is_ok_and(|msg| client.tx().try_send(msg).is_ok()) {
                // A missing lifecycle event would leave a stale view of the fleet.
                client.disconnect();
            }
        }
    }
}

pub fn route_position(state: &SharedState, clients: &mut Clients, pos: PosPayload, seq: u32) {
    let Some(monitor) = clients
        .values_mut()
        .find(|c| c.username() == Some(SUPERVISOR_USERNAME))
    else {
        return;
    };
    let msg = ProtocolMessage::new(MsgType::Pos, seq, pos.to_string())
        .expect("a validated position fits in one frame");
    if let Some(addr) = monitor.live_udp_addr(UDP_ENDPOINT_TIMEOUT)
        && let Some(socket) = state.udp_socket.get()
    {
        monitor.clear_position(pos.drone_id);
        if let Err(e) = socket.try_send_to(&msg.to_bytes(), addr) {
            tracing::debug!("dropped supervisor datagram: {e}");
        }
    } else {
        monitor.queue_position(pos.drone_id, msg);
    }
}

pub(crate) enum PositionSource {
    Tcp(u64),
    Udp(SocketAddr),
}

pub(crate) fn update_drone_position(
    state: &SharedState,
    source: PositionSource,
    msg: &ProtocolMessage,
) -> Result<(), String> {
    let pos = msg
        .payload
        .parse::<PosPayload>()
        .map_err(|e| e.to_string())?;
    validate_move_position(pos.x, pos.y)?;
    validate_velocity(pos.vx, pos.vy)?;

    let mut clients = state.clients.lock_or_recover();
    let client = match source {
        PositionSource::Tcp(id) => clients.get_mut(&id).ok_or("client not found")?,
        PositionSource::Udp(addr) => {
            let client = clients
                .values_mut()
                .find(|c| c.udp_address == Some(addr))
                .ok_or("unregistered UDP peer")?;
            if let Some(last) = client.last_udp_seq
                && !is_newer(msg.id, last)
            {
                return Ok(());
            }
            client
        }
    };
    let drone = client
        .drone
        .as_mut()
        .ok_or("no drone assigned to this client")?;
    if drone.drone_id != pos.drone_id {
        return Err("invalid drone".into());
    }
    let Some(seq) = drone.update_position(&pos) else {
        return Ok(());
    };
    if matches!(source, PositionSource::Udp(_)) {
        client.last_udp_seq = Some(msg.id);
        client.udp_last_seen = Some(Instant::now());
    }
    if drone.status == DroneStatus::Completed {
        route_status(&mut clients, pos.drone_id, DroneStatus::Completed, None);
    }
    route_position(state, &mut clients, pos, seq);
    Ok(())
}
