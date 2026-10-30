use std::{
    io::{self},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt},
    sync::mpsc,
    task,
    time::Instant,
};

use tracing::{debug, info, warn};

use crate::{
    client::Client,
    helper::{check_username, get_broadcast_recipients},
    protocol::{MAX_MSG_LENGTH, ProtocolMessage, build_message, parse_message, read_part},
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
        if msg_len < 12 || msg_len > MAX_MSG_LENGTH {
            warn!(msg_len, "invalid message length");
            state.metrics.lock().unwrap().add_error_event();

            match build_message("ERR", None, String::from("invalid message length")) {
                Ok(m) => {
                    if tx.send(m).await.is_err() {
                        warn!("write task for this client ended");
                    }
                }
                Err(e) => {
                    warn!("failed to build message: {:?}", e);
                    state.metrics.lock().unwrap().add_error_event();
                }
            }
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

                match build_message("ERR", e.request_msg_id, e.err) {
                    Ok(m) => {
                        if tx.send(m).await.is_err() {
                            warn!("write task for this client ended");
                        }
                    }
                    Err(e) => {
                        warn!("failed to build message: {:?}", e);
                        state.metrics.lock().unwrap().add_error_event();
                    }
                }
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

        match parsed_msg.message_type.as_str() {
            "TST" => {
                // echo TST message
                if let Err(e) = tx.send(parsed_msg).await {
                    warn!("failed to echo TST message: {:?}", e);
                    break;
                }
            }
            "MET" => {
                let metrics_json = state.metrics.lock().unwrap().to_string().unwrap();
                match build_message("MET", Some(parsed_msg.id), metrics_json) {
                    Ok(m) => {
                        debug!(m.payload);
                        if let Err(e) = tx.send(m).await {
                            warn!("failed to send MET message: {:?}", e);
                            break;
                        }
                    }
                    Err(e) => {
                        warn!("failed to build MET message: {:?}", e);
                        state.metrics.lock().unwrap().add_error_event();
                        break;
                    }
                };
            } // MET type
            "USR" => {
                if parsed_msg.payload.len() == 0 {
                    state.metrics.lock().unwrap().add_error_event();

                    match build_message(
                        "ERR",
                        Some(parsed_msg.id),
                        String::from("missing username payload"),
                    ) {
                        Ok(m) => {
                            if let Err(e) = tx.send(m).await {
                                warn!("failed to send error message to client: {:?}", e);
                                break;
                            }
                        }
                        Err(e) => {
                            warn!("failed to build error message: {:?}", e);
                            state.metrics.lock().unwrap().add_error_event();
                            break;
                        }
                    }
                    continue;
                }

                let result = check_username(&state, client_id, parsed_msg.payload.clone());

                match result {
                    Ok(()) => {
                        if let Err(e) = tx.send(parsed_msg).await {
                            warn!("failed to echo USR message: {:?}", e);
                            break;
                        }
                    }
                    Err(e) => {
                        state.metrics.lock().unwrap().add_error_event();

                        match build_message("ERR", Some(parsed_msg.id), e) {
                            Ok(m) => {
                                if let Err(e) = tx.send(m).await {
                                    warn!("failed to send error message: {:?}", e);
                                }
                            }
                            Err(e) => {
                                warn!("failed to build error message: {:?}", e);
                                state.metrics.lock().unwrap().add_error_event();
                            }
                        }
                        break;
                    }
                }
            } // USR type
            "MSG" => {
                // extract channel and content from payload
                let parts: Vec<&str> = parsed_msg.payload.splitn(2, ' ').collect();
                // if can't extract both channel and chat content from the payload, send ERR message to client
                if parts.len() < 2 {
                    state.metrics.lock().unwrap().add_error_event();
                    warn!(
                        "missing information in payload -- payload format should be <channel_name> <chat_content>"
                    );
                    match build_message(
                        "ERR",
                        Some(parsed_msg.id),
                        String::from(
                            "missing information in payload -- payload format should be <channel_name> <chat_content>",
                        ),
                    ) {
                        Ok(m) => {
                            if let Err(e) = tx.send(m).await {
                                warn!("failed to send error message: {:?}", e);
                            }
                        }
                        Err(e) => {
                            warn!("failed to build error message: {:?}", e);
                            state.metrics.lock().unwrap().add_error_event();
                        }
                    }
                    break;
                }

                let channel = parts[0];
                let content = parts[1];

                let result = get_broadcast_recipients(&state, client_id, channel);
                if result.is_err() {
                    state.metrics.lock().unwrap().add_error_event();
                    match build_message("ERR", Some(parsed_msg.id), result.unwrap_err().to_string())
                    {
                        Ok(m) => {
                            if let Err(e) = tx.send(m).await {
                                warn!("failed to send error message to client: {:?}", e);
                            }
                        }
                        Err(e) => {
                            state.metrics.lock().unwrap().add_error_event();
                            warn!("failed to build error message: {:?}", e);
                        }
                    }
                    break;
                }

                let (sender, recipients) = result.unwrap();
                let mut disconnect = false;

                // broadcast request chat message to all users in the channel
                for recipient_client in recipients {
                    match build_message(
                        "MSG",
                        Some(recipient_client.2),
                        format!("{} {} {}", sender, channel, content),
                    ) {
                        Ok(m) => match recipient_client.1.try_send(m) {
                            Ok(()) => (),
                            Err(mpsc::error::TrySendError::Full(_)) => {
                                warn!("client's channel is full. dropping message...");
                                state.metrics.lock().unwrap().add_error_event();
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => {
                                warn!("client's channel is closed");
                                // disconnect when the sender's write task is closed but not when a recipient's write task is closed
                                if recipient_client.0 == client_id {
                                    disconnect = true;
                                }
                            }
                        },
                        Err(e) => {
                            warn!("cannot build MSG message: {}", e);
                            state.metrics.lock().unwrap().add_error_event();
                        }
                    };
                }

                if disconnect {
                    break;
                }
            } // MSG type
            _ => {
                warn!("invalid message type");
                match build_message(
                    "ERR",
                    Some(parsed_msg.id),
                    String::from("invalid message type"),
                ) {
                    Ok(m) => {
                        if tx.send(m).await.is_err() {
                            warn!("write task for this client ended");
                        }
                    }
                    Err(e) => {
                        warn!("failed to build message: {}", e);
                    }
                }
                state.metrics.lock().unwrap().add_error_event();
                break;
            }
        }
    } // end of read loop

    // Drop client connection
    state.clients.lock().unwrap().remove(&client_id);
    info!("Removed client {} from state", address);
    Ok(())
}
