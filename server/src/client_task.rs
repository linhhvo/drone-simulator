use std::{io, net::SocketAddr, sync::Arc, time::Duration};

use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt},
    sync::mpsc,
    task,
    time::Instant,
};

use tracing::{debug, info, warn};

use crate::{
    client::Client,
    map::initialize_map,
    message_handlers::{handle_lst, handle_met, handle_msg, handle_tsk, handle_tst, handle_usr},
    protocol::{MAX_MSG_LENGTH, ProtocolMessage, parse_message, read_part, send_msg},
    shared_state::SharedState,
};

pub async fn client_task<S>(
    client_id: u64,
    state: Arc<SharedState>,
    socket: S,
    address: SocketAddr,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    let (tx, mut rx) = mpsc::channel::<ProtocolMessage>(64);
    let client = Client::new(tx.clone(), address);
    state.clients.lock().unwrap().insert(client_id, client);

    let (mut read_half, mut write_half) = tokio::io::split(socket);

    let state_for_writer = Arc::clone(&state);
    // separate task for writing message to client
    task::spawn(async move {
        while let Some(m) = rx.recv().await {
            if let Err(e) = write_half.write_all(&m.to_bytes()).await {
                warn!("failed to send message to client: {:?}", e);
                state_for_writer.metrics.lock().unwrap().add_error_event();
                break;
            }
        }
        // Send TLS close_notify and close the write side once there is nothing left to send.
        let _ = write_half.shutdown().await;
    });

    // send map info to client upon connection
    if initialize_map(&tx, &state).await.is_err() {
        state.metrics.lock().unwrap().add_error_event();
        state.clients.lock().unwrap().remove(&client_id);
        info!("Removed client {} from state", address);
        return Ok(());
    }

    loop {
        let mut msg_buf = vec![0u8; MAX_MSG_LENGTH];

        // Wait for the first byte of the next message. An idle client is fine: no timeout here.
        if !read_part(
            &mut read_half,
            &mut msg_buf[..1],
            None,
            false,
            &state,
            address,
        )
        .await
        {
            break;
        }

        // Once a message has started, the rest of it must arrive before this deadline.
        // One deadline for the whole message, so a trickle of bytes can't keep resetting it.
        let deadline = Instant::now() + Duration::from_secs(5);
        if !read_part(
            &mut read_half,
            &mut msg_buf[1..4],
            Some(deadline),
            true,
            &state,
            address,
        )
        .await
        {
            break;
        }

        let msg_len = u32::from_be_bytes(msg_buf[..4].try_into().unwrap()) as usize;
        debug!(msg_len);
        // If length is outside of bound [12, protocol::MAX_MSG_LENGTH], write ERR message to client
        if !(12..=MAX_MSG_LENGTH).contains(&msg_len) {
            warn!(msg_len, "invalid message length");
            state.metrics.lock().unwrap().add_error_event();

            // ignore Err sent from send_err because this branch is breaking out of the read loop anyway
            send_msg("ERR", &tx, None, "invalid message length", &state)
                .await
                .ok();
            break;
        }

        // Read the rest of the message
        if !read_part(
            &mut read_half,
            &mut msg_buf[4..msg_len],
            Some(deadline),
            true,
            &state,
            address,
        )
        .await
        {
            break;
        }

        let parsed_msg = match parse_message(msg_len, msg_buf[..msg_len].to_vec()) {
            Ok(m) => {
                state.metrics.lock().unwrap().add_message();
                m
            }
            Err(e) => {
                warn!("failed to parse message: {:?}", e.err);
                state.metrics.lock().unwrap().add_error_event();

                send_msg("ERR", &tx, e.request_msg_id, e.err.as_str(), &state)
                    .await
                    .ok();
                break;
            }
        };

        info!(
            client = address.to_string(),
            msg_id = parsed_msg.id,
            msg_length = parsed_msg.length,
            msg_type = parsed_msg.message_type,
            "received message",
        );

        let handler_result: Result<(), String> = match parsed_msg.message_type.as_str() {
            "TST" => handle_tst(&tx, parsed_msg).await,
            "MET" => handle_met(&state, parsed_msg, &tx).await,
            "USR" => handle_usr(&state, parsed_msg, &tx, client_id).await,
            "MSG" => handle_msg(&state, parsed_msg, &tx, client_id).await,
            "TSK" => handle_tsk(&state, parsed_msg, &tx, client_id).await,
            "LST" => handle_lst(&state, parsed_msg, &tx).await,
            _ => Err(String::from("invalid message type")),
        };

        if handler_result.is_err() {
            break;
        }
    } // end of read loop

    // Drop client connection
    state.clients.lock().unwrap().remove(&client_id);
    info!("Removed client {} from state", address);
    Ok(())
}
