use std::{io, net::SocketAddr, sync::Arc, time::Duration};

use common::{
    logic::DroneStatus,
    message::{
        HEADER_LENGTH, LIVENESS_TIMEOUT, MAX_MSG_LENGTH, MsgType, ProtocolMessage,
        SHUTDOWN_TIMEOUT, parse_message,
    },
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt},
    sync::mpsc,
    task,
    time::{Instant, timeout, timeout_at},
};

use tracing::{debug, info, warn};

use crate::{
    client::Client,
    helpers::route_status,
    message_handlers::{handle_lst, handle_met, handle_pos, handle_tsk, handle_tst, handle_usr},
    protocol::{read_part, send_msg},
    shared_state::{LockExt, SharedState},
};

const CLIENT_QUEUE_CAPACITY: usize = 64;

pub async fn client_task<S>(
    client_id: u64,
    state: Arc<SharedState>,
    socket: S,
    address: SocketAddr,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    let (tx, mut rx) = mpsc::channel::<ProtocolMessage>(CLIENT_QUEUE_CAPACITY);
    let client = Client::new(tx.clone(), address);
    let cancel = client.cancel_token.clone();
    let positions = client.position_ready.clone();
    state.clients.lock_or_recover().insert(client_id, client);

    let (mut read_half, mut write_half) = tokio::io::split(socket);

    let state_for_writer = Arc::clone(&state);
    let writer_cancel = cancel.clone();
    task::spawn(async move {
        loop {
            let msg = tokio::select! {
                biased;
                _ = writer_cancel.cancelled() => break,
                msg = rx.recv() => msg,
                _ = positions.notified() => {
                    let mut clients = state_for_writer.clients.lock_or_recover();
                    let Some(client) = clients.get_mut(&client_id) else { break };
                    let Some(msg) = client.take_position() else { continue };
                    Some(msg)
                }
            };
            let Some(msg) = msg else { break };
            match timeout(
                Duration::from_secs(5),
                write_half.write_all(&msg.to_bytes()),
            )
            .await
            {
                Ok(Ok(())) => continue,
                Ok(Err(e)) => match e.kind() {
                    io::ErrorKind::BrokenPipe
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted => {
                        debug!("client {address} disconnected: {e}");
                    }
                    _ => {
                        warn!("failed to send message to client {address}: {e}");
                        state_for_writer.metrics.lock_or_recover().add_error_event();
                    }
                },
                Err(_) => warn!("write to client {address} timed out"),
            }
            writer_cancel.cancel();
            return;
        }
        let _ = timeout(SHUTDOWN_TIMEOUT, write_half.shutdown()).await;
    });

    let mut msg_buf = vec![0u8; MAX_MSG_LENGTH];
    let mut expires_at = Instant::now() + LIVENESS_TIMEOUT;
    let result = loop {
        let first_byte = read_part(
            &mut read_half,
            &mut msg_buf[..1],
            None,
            &state,
            address,
            &cancel,
        );
        match timeout_at(expires_at, first_byte).await {
            Ok(true) => {}
            Ok(false) => break Ok(()),
            Err(_) => {
                warn!("client {address} liveness timeout");
                state.metrics.lock_or_recover().add_error_event();
                break Ok(());
            }
        }

        let deadline = expires_at.min(Instant::now() + Duration::from_secs(5));
        if !read_part(
            &mut read_half,
            &mut msg_buf[1..4],
            Some(deadline),
            &state,
            address,
            &cancel,
        )
        .await
        {
            break Ok(());
        }

        let msg_len = u32::from_be_bytes(msg_buf[..4].try_into().unwrap()) as usize;
        if !(HEADER_LENGTH..=MAX_MSG_LENGTH).contains(&msg_len) {
            warn!(msg_len, "invalid message length");
            state.metrics.lock_or_recover().add_error_event();

            break send_msg(MsgType::Err, &tx, None, "invalid message length", &state).await;
        }

        if !read_part(
            &mut read_half,
            &mut msg_buf[4..msg_len],
            Some(deadline),
            &state,
            address,
            &cancel,
        )
        .await
        {
            break Ok(());
        }

        let parsed_msg = match parse_message(&msg_buf[..msg_len]) {
            Ok(m) => {
                expires_at = Instant::now() + LIVENESS_TIMEOUT;
                state.metrics.lock_or_recover().add_message();
                m
            }
            Err(e) => {
                warn!("failed to parse message: {:?}", e.err);
                state.metrics.lock_or_recover().add_error_event();

                break send_msg(MsgType::Err, &tx, e.request_msg_id, &e.err, &state).await;
            }
        };

        debug!(
            client = %address,
            msg_id = parsed_msg.id,
            msg_length = parsed_msg.frame_len(),
            msg_type = %parsed_msg.message_type,
            "received message",
        );

        let kind = parsed_msg.message_type;
        let handler_result = match kind {
            MsgType::Tst => handle_tst(&tx, parsed_msg).await,
            MsgType::Met => handle_met(&state, parsed_msg, &tx).await,
            MsgType::Usr => handle_usr(&state, parsed_msg, &tx, client_id).await,
            MsgType::Tsk => handle_tsk(&state, parsed_msg, &tx, client_id).await,
            MsgType::Lst => handle_lst(&state, parsed_msg, &tx, client_id).await,
            MsgType::Pos => handle_pos(&state, parsed_msg, &tx, client_id).await,
            _ => {
                warn!("invalid message type");
                break Ok(());
            }
        };

        if let Err(e) = handler_result {
            break Err(format!("{kind} handler failed: {e}"));
        }
    };

    let mut clients = state.clients.lock_or_recover();
    if let Some(drone) = clients.remove(&client_id).and_then(|c| c.drone) {
        route_status(
            &mut clients,
            drone.drone_id,
            DroneStatus::Disconnected,
            None,
        );
    }
    info!("Removed client {} from state", address);
    // A disconnected writer can close the reply queue while a handler is waiting.
    if cancel.is_cancelled() {
        return Ok(());
    }
    result.map_err(io::Error::other)
}
