use std::{io, net::SocketAddr};

use common::message::{MsgType, ProtocolMessage};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    sync::mpsc::{Sender, error::TrySendError},
    time::{Instant, timeout_at},
};
use tracing::{debug, info, warn};

use crate::{
    helpers::disconnect_client,
    shared_state::{LockExt, SharedState},
};

/// Build and send message to the client
pub async fn send_msg(
    msg_type: MsgType,
    tx: &Sender<ProtocolMessage>,
    id: Option<u32>,
    payload: &str,
    state: &SharedState,
) -> Result<(), String> {
    if msg_type == MsgType::Err {
        warn!(payload);
    }
    let id = id.unwrap_or_else(stdrandom::random_u32);
    match ProtocolMessage::new(msg_type, id, payload) {
        Ok(m) => {
            debug!(%msg_type, id, payload, "sent message");
            if let Err(e) = tx.send(m).await {
                warn!("failed to send {:?} message: {:?}", msg_type, e);
                return Err("failed to send message".to_string());
            }
        }
        Err(e) => {
            warn!("failed to build {:?} message: {:?}", msg_type, e);
            state.metrics.lock_or_recover().add_error_event();
            return Err("failed to build message".to_string());
        }
    }
    Ok(())
}

/// Sends one message of `msg_type` to every registered client in `channel`
pub fn broadcast_msg(
    state: &SharedState,
    channel: &str,
    msg_type: MsgType,
    payload: String,
) -> Result<(), &'static str> {
    let channel_exists = state
        .available_channels
        .lock_or_recover()
        .iter()
        .any(|c| c == channel);
    if !channel_exists {
        return Err("invalid channel");
    }

    let template = ProtocolMessage::new(msg_type, 0, payload).map_err(|e| {
        warn!("failed to build {msg_type:?} broadcast: {e}");
        "failed to build message"
    })?;

    let mut dropped = 0;
    let mut unresponsive: Vec<u64> = Vec::new();

    {
        let mut clients = state.clients.lock_or_recover();
        for (&id, client) in clients.iter_mut() {
            if !client.is_registered() || !client.in_channel(channel) {
                continue;
            }
            let mut msg = template.clone();
            msg.id = client.next_msg_id();

            match client.tx().try_send(msg) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => {
                    warn!("client {id}'s channel is full, dropping {msg_type}");
                    dropped += 1;
                }
                Err(TrySendError::Closed(_)) => unresponsive.push(id),
            }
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

    Ok(())
}

/// Reads exactly `buf.len()` bytes, giving up at `deadline` if one is given.
/// Returns false when the connection should be dropped, after logging and counting why.
/// `mid_frame` says whether part of a message has already arrived.
pub async fn read_part<R: AsyncRead + Unpin>(
    read_half: &mut R,
    buf: &mut [u8],
    deadline: Option<Instant>,
    mid_frame: bool,
    state: &SharedState,
    address: SocketAddr,
) -> bool {
    let result = match deadline {
        Some(d) => match timeout_at(d, read_half.read_exact(buf)).await {
            Ok(r) => r,
            Err(_) => {
                warn!("timed out waiting for the rest of a message from {address}");
                state.metrics.lock_or_recover().add_error_event();
                return false;
            }
        },
        None => read_half.read_exact(buf).await,
    };

    match result {
        Ok(_) => true,
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof && !mid_frame => {
            info!("Client {address} disconnected");
            false
        }
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
            warn!("Client {address} disconnected in the middle of a message");
            state.metrics.lock_or_recover().add_error_event();
            false
        }
        Err(e) => {
            warn!("Error reading from client {address}: {e:?}");
            state.metrics.lock_or_recover().add_error_event();
            false
        }
    }
}
