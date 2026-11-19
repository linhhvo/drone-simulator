use common::message::{MAX_MSG_LENGTH, MsgType, ProtocolMessage, parse_message};
use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::net::UdpSocket;
use tracing::{debug, warn};

use crate::{
    message_handlers::handle_pos,
    shared_state::{LockExt, SharedState},
};

pub async fn udp_task(socket: Arc<UdpSocket>, state: Arc<SharedState>) {
    let mut buf = vec![0u8; MAX_MSG_LENGTH];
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
    // parse_message indexes into the buffer, so check the length first
    let declared = data
        .get(..4)
        .map(|b| u32::from_be_bytes(b.try_into().unwrap()) as usize);
    if data.len() < 12 || declared != Some(data.len()) {
        warn!(%src, "malformed udp datagram");
        state.metrics.lock_or_recover().add_error_event();
        return;
    }
    let msg = match parse_message(data.len(), data.to_vec()) {
        Ok(m) => m,
        Err(e) => {
            warn!(%src, "bad udp message: {}", e.err);
            return;
        }
    };
    state.metrics.lock_or_recover().add_message();

    match msg.message_type {
        MsgType::Udp => register_peer(state, socket, src, msg).await,
        MsgType::Pos => {
            let sender = {
                let mut clients = state.clients.lock_or_recover();
                clients
                    .iter_mut()
                    .find(|(_, c)| c.udp_address == Some(src))
                    .map(|(&id, c)| {
                        c.udp_last_seen = Some(Instant::now());
                        (id, c.accept_udp_seq(msg.id))
                    })
            };

            match sender {
                None => debug!(%src, "POS from unregistered udp peer, dropped"),
                Some((_, false)) => {} // stale or duplicate
                Some((client_id, true)) => {
                    // No ERR reply over UDP: just log and drop
                    if let Err(e) = handle_pos(state, msg, None, client_id).await {
                        debug!(%src, "rejected udp POS: {e}");
                    }
                }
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
