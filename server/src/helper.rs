use tokio::sync::mpsc;
use tracing::warn;

use crate::{client, protocol::ProtocolMessage, shared_state::SharedState};

/// Check if username in request USR message is available and register if username is available
pub fn check_username(
    state: &SharedState,
    client_id: u64,
    payload: String,
) -> core::result::Result<Option<u32>, &'static str> {
    let mut clients = state.clients.lock().unwrap();
    let username_taken = clients
        .values()
        .any(|c| c.username().as_deref() == Some(payload.as_str()));
    if username_taken {
        return Err("username already taken");
    }

    clients
        .get_mut(&client_id)
        .ok_or("client not found")?
        .register_user(payload.clone(), String::from("general"))
        .map_err(|e| {
            warn!("failed to register user: {:?}", e);
            "failed to register user"
        })
}

/// Gets all clients that are in the channel to broadcast message.
/// Returns the sender client's username and a vector of recipient's client ID, channel senders and message ID
pub fn get_broadcast_recipients(
    state: &SharedState,
    client_id: u64,
    channel: &str,
) -> core::result::Result<(String, Vec<(u64, mpsc::Sender<ProtocolMessage>, u32)>), &'static str> {
    if !state
        .available_channels
        .lock()
        .unwrap()
        .contains(&channel.to_string())
    {
        return Err("invalid channel");
    }

    let mut clients = state.clients.lock().unwrap();

    let sender = clients
        .get(&client_id)
        .ok_or("client not found")?
        .username()
        .ok_or("user is not registered for this client")?;

    let recipients = clients
        .iter_mut()
        .filter(|(_, c)| c.is_registered() && c.in_channel(channel))
        .map(|(id, c)| (*id, c.tx(), c.next_msg_id()))
        .collect();

    Ok((sender, recipients))
}

pub fn disconnect_client(state: &SharedState, client_id: u64) {
    if let Some(client) = state.clients.lock().unwrap().get(&client_id) {
        warn!("force disconnecting client {}", client.address());
        client.disconnect();
    }
}
