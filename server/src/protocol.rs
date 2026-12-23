use std::{io, net::SocketAddr};

use common::message::{MsgType, ProtocolMessage};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    sync::mpsc::Sender,
    time::{Instant, timeout_at},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::shared_state::{LockExt, SharedState};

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
            debug!(%msg_type, id, "queueing message");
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

/// Read exactly `buf.len()` bytes unless the session is cancelled or the deadline expires.
/// Returns false when the connection should be dropped.
/// `mid_frame` says whether part of a message has already arrived.
pub async fn read_part<R: AsyncRead + Unpin>(
    read_half: &mut R,
    buf: &mut [u8],
    deadline: Option<Instant>,
    mid_frame: bool,
    state: &SharedState,
    address: SocketAddr,
    cancel: &CancellationToken,
) -> bool {
    let read = cancel.run_until_cancelled(read_half.read_exact(buf));
    let result = match deadline {
        Some(d) => match timeout_at(d, read).await {
            Ok(r) => r,
            Err(_) => {
                warn!("timed out waiting for the rest of a message from {address}");
                state.metrics.lock_or_recover().add_error_event();
                return false;
            }
        },
        None => read.await,
    };
    let Some(result) = result else { return false };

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
