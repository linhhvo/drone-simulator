use common::message::{MsgType, ProtocolMessage, UDP_RECV_BUFFER_SIZE, parse_datagram};
use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::net::UdpSocket;
use tracing::{debug, warn};

use crate::{
    helpers::{PositionSource, update_drone_position},
    shared_state::{LockExt, SharedState},
};

pub async fn udp_task(socket: Arc<UdpSocket>, state: Arc<SharedState>) {
    let mut buf = vec![0u8; UDP_RECV_BUFFER_SIZE];
    loop {
        match socket.recv_from(&mut buf).await {
            Ok((n, src)) => handle_datagram(&state, &socket, src, &buf[..n]).await,
            Err(e) => {
                warn!("udp recv failed: {e}");
                state.metrics.lock_or_recover().add_error_event();
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
}

async fn handle_datagram(state: &SharedState, socket: &UdpSocket, src: SocketAddr, data: &[u8]) {
    let msg = match parse_datagram(data) {
        Ok(m) => m,
        Err(e) => {
            state.metrics.lock_or_recover().add_error_event();
            warn!(%src, "invalid udp message: {}", e.err);
            return;
        }
    };

    state.metrics.lock_or_recover().add_message();

    match msg.message_type {
        MsgType::Udp => register_peer(state, socket, src, msg).await,
        MsgType::Pos => {
            if let Err(e) = update_drone_position(state, PositionSource::Udp(src), &msg) {
                debug!(%src, "rejected udp POS: {e}");
            }
        }
        other => debug!(%src, "ignoring {other} over udp"),
    }
}

async fn register_peer(
    state: &SharedState,
    socket: &UdpSocket,
    src: SocketAddr,
    msg: ProtocolMessage,
) {
    let Ok(token) = msg.payload.trim().parse::<u64>() else {
        return;
    };
    {
        let mut clients = state.clients.lock_or_recover();
        let Some(client) = clients
            .values_mut()
            .find(|c| c.is_registered() && c.udp_token == token)
        else {
            warn!(%src, "udp registration with unknown token");
            return;
        };
        client.udp_address = Some(src);
        client.udp_last_seen = Some(Instant::now())
    };
    // Echo it back as the ack. The client retries until it sees this.
    let _ = socket.send_to(&msg.to_bytes(), src).await;
}
