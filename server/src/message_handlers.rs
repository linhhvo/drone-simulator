use tokio::sync::mpsc::{self, Sender};
use tracing::{debug, warn};

use crate::{
    helper::{check_username, get_broadcast_recipients},
    protocol::{ProtocolMessage, build_message},
    shared_state::SharedState,
};

/// Build error message and send to client
pub async fn send_err(
    tx: &Sender<ProtocolMessage>,
    id: Option<u32>,
    msg: &str,
    state: &SharedState,
) -> Result<(), &'static str> {
    match build_message("ERR", id, msg.to_string()) {
        Ok(m) => {
            if let Err(e) = tx.send(m).await {
                warn!("failed to send error message: {:?}", e);
                return Err("failed to send error message");
            }
        }
        Err(e) => {
            warn!("failed to build error message: {:?}", e);
            state.metrics.lock().unwrap().add_error_event();
            return Err("failed to build error message");
        }
    }
    Ok(())
}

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
    let metrics_json = state.metrics.lock().unwrap().to_string().unwrap();
    match build_message("MET", Some(parsed_msg.id), metrics_json) {
        Ok(m) => {
            debug!(m.payload);
            if let Err(e) = tx.send(m).await {
                warn!("failed to send MET message: {:?}", e);
                return Err(e.to_string());
            }
        }
        Err(e) => {
            warn!("failed to build MET message: {:?}", e);
            state.metrics.lock().unwrap().add_error_event();
            return Err(e);
        }
    };
    Ok(())
}

pub async fn handle_usr(
    state: &SharedState,
    parsed_msg: ProtocolMessage,
    tx: &Sender<ProtocolMessage>,
    client_id: u64,
) -> Result<(), String> {
    if parsed_msg.payload.len() == 0 {
        state.metrics.lock().unwrap().add_error_event();
        if let Err(e) = send_err(tx, Some(parsed_msg.id), "missing username payload", state).await {
            return Err(e.to_string());
        }
        return Ok(());
    }

    let result = check_username(&state, client_id, parsed_msg.payload.clone());

    match result {
        Ok(()) => {
            if let Err(e) = tx.send(parsed_msg).await {
                warn!("failed to echo USR message: {:?}", e);
                return Err(e.to_string());
            }
        }
        Err(e) => {
            state.metrics.lock().unwrap().add_error_event();

            send_err(tx, Some(parsed_msg.id), &e.to_string(), state)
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
        state.metrics.lock().unwrap().add_error_event();
        warn!(
            "missing information in payload -- payload format should be <channel_name> <chat_content>"
        );
        send_err(tx, Some(parsed_msg.id), "missing information in payload -- payload format should be <channel_name> <chat_content>", state).await.ok();

        // return Ok(());
        return Err(String::from("missing information in payload"));
    }

    let channel = parts[0];
    let content = parts[1];

    let result = get_broadcast_recipients(&state, client_id, channel);
    if result.is_err() {
        let err_msg = result.unwrap_err();
        state.metrics.lock().unwrap().add_error_event();
        send_err(tx, Some(parsed_msg.id), err_msg, state).await.ok();
        // return Ok(());
        return Err(err_msg.to_string());
    }

    let (sender, recipients) = result.unwrap();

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
                        return Err(String::from("server's write task is closed"));
                    }
                }
            },
            Err(e) => {
                warn!("cannot build MSG message: {}", e);
                state.metrics.lock().unwrap().add_error_event();
            }
        };
    }

    Ok(())
}
