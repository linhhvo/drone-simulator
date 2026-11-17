use std::{io, net::SocketAddr};

use tokio::{
    io::{AsyncRead, AsyncReadExt},
    sync::mpsc::{Sender, error::TrySendError},
    time::{Instant, timeout_at},
};
use tracing::{debug, info, warn};

use crate::{
    helper::disconnect_client,
    shared_state::{LockExt, SharedState},
};

#[derive(Debug, PartialEq, Clone)]
pub struct ProtocolMessage {
    pub length: usize,
    pub id: u32,
    pub message_type: String,
    pub payload: String,
}

#[derive(Debug, PartialEq)]
pub struct MsgReadError {
    pub request_msg_id: Option<u32>,
    pub err: String,
}

const VALID_MSG_TYPES: [&str; 13] = [
    "TST ", "USR ", "ERR ", "MSG ", "MET ", "MAP ", "OBS ", "TSK ", "STT ", "POS ", "VEL ", "LST ",
    "INF ",
];
pub const MAX_MSG_LENGTH: usize = 4096;

impl ProtocolMessage {
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut msg_bytes: Vec<u8> = Vec::new();
        msg_bytes.extend(&(self.length as u32).to_be_bytes());
        msg_bytes.extend(self.id.to_be_bytes());
        msg_bytes.extend(format!("{} ", self.message_type).as_bytes());
        msg_bytes.extend(self.payload.as_bytes());
        msg_bytes
    }
}

pub fn build_message(
    msg_type: &str,
    msg_id: Option<u32>,
    msg_payload: String,
) -> Result<ProtocolMessage, String> {
    let length = 12 + msg_payload.len();
    let id = msg_id.unwrap_or_else(stdrandom::random_u32);

    if !VALID_MSG_TYPES.contains(&format!("{} ", msg_type).as_str()) {
        debug!(
            "got message type: {:?} -- valid message types: {:?}",
            msg_type, VALID_MSG_TYPES
        );
        return Err(String::from("invalid message type"));
    };

    Ok(ProtocolMessage {
        length,
        id,
        message_type: msg_type.to_uppercase(),
        payload: msg_payload,
    })
}

/// Deconstruct bytes buffer to message header components and validate content: length, ID, message type, payload.
/// Decode each component to corresponding readable types then returns a TcpMessage instance.
pub fn parse_message(length: usize, msg_buf: Vec<u8>) -> Result<ProtocolMessage, MsgReadError> {
    let id = u32::from_be_bytes(msg_buf[4..8].try_into().unwrap());

    let msg_type = match str::from_utf8(&msg_buf[8..12]) {
        Ok(t) => t,
        Err(e) => {
            debug!("message type bytes: {:?}", &msg_buf[8..12]);
            return Err(MsgReadError {
                request_msg_id: Some(id),
                err: format!("cannot convert message type bytes to string: {}", e),
            });
        }
    };
    if !VALID_MSG_TYPES.contains(&msg_type) {
        debug!(
            "got message type: {:?} -- valid message types: {:?}",
            msg_type, VALID_MSG_TYPES
        );
        return Err(MsgReadError {
            request_msg_id: Some(id),
            err: String::from("invalid message type"),
        });
    }

    let payload = match str::from_utf8(&msg_buf[12..length]) {
        Ok(p) => p.trim(),
        Err(e) => {
            return Err(MsgReadError {
                request_msg_id: Some(id),
                err: String::from(format!("cannot convert payload bytes to string: {}", e)),
            });
        }
    };

    Ok(ProtocolMessage {
        length,
        id,
        message_type: String::from(msg_type.trim()),
        payload: String::from(payload),
    })
}

/// Build and send message to the client
pub async fn send_msg(
    msg_type: &str,
    tx: &Sender<ProtocolMessage>,
    id: Option<u32>,
    msg: &str,
    state: &SharedState,
) -> Result<(), String> {
    if msg_type == "ERR" {
        warn!(msg);
    }
    match build_message(msg_type, id, msg.to_string()) {
        Ok(m) => {
            debug!(msg_type, id, msg, "sent message");
            if let Err(e) = tx.send(m).await {
                warn!("failed to send {} message: {:?}", msg_type, e);
                return Err("failed to send message".to_string());
            }
        }
        Err(e) => {
            warn!("failed to build {} message: {:?}", msg_type, e);
            state.metrics.lock_or_recover().add_error_event();
            return Err("failed to build message".to_string());
        }
    }
    Ok(())
}

/// Sends one message of `msg_type` to every registered client in `channel`,
/// optionally skipping `exclude` (e.g. the sender).
/// Returns how many clients the message was queued for.
pub fn broadcast_msg(
    state: &SharedState,
    channel: &str,
    exclude: Option<u64>,
    msg_type: &str,
    payload: String,
) -> Result<usize, &'static str> {
    let channel_exists = state
        .available_channels
        .lock_or_recover()
        .iter()
        .any(|c| c == channel);
    if !channel_exists {
        return Err("invalid channel");
    }

    let template = build_message(msg_type, Some(0), payload).map_err(|e| {
        warn!("failed to build {msg_type} broadcast: {e}");
        "failed to build message"
    })?;

    let mut delivered = 0;
    let mut dropped = 0;
    let mut unresponsive: Vec<u64> = Vec::new();

    {
        let mut clients = state.clients.lock_or_recover();
        for (&id, client) in clients.iter_mut() {
            if exclude == Some(id) || !client.is_registered() || !client.in_channel(channel) {
                continue;
            }
            let mut msg = template.clone();
            msg.id = client.next_msg_id();

            match client.tx().try_send(msg) {
                Ok(()) => delivered += 1,
                Err(TrySendError::Full(_)) => {
                    warn!("client {id}'s channel is full, dropping {msg_type}");
                    dropped += 1;
                }
                Err(TrySendError::Closed(_)) => unresponsive.push(id),
            }
        }
    } // clients lock released here

    if dropped > 0 {
        let mut metrics = state.metrics.lock_or_recover();
        for _ in 0..dropped {
            metrics.add_error_event();
        }
    }
    for id in unresponsive {
        disconnect_client(state, id); // locks `clients` itself
    }

    Ok(delivered)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_msg_valid() {
        let result = build_message("TST", Some(1), String::from("test"));
        let expected = ProtocolMessage {
            length: 16,
            id: 1,
            message_type: String::from("TST"),
            payload: String::from("test"),
        };
        assert_eq!(result.unwrap(), expected);
    }

    #[test]
    fn build_msg_invalid() {
        let result = build_message("CAT", Some(1), String::from("test"));
        assert_eq!(result.err().unwrap(), "invalid message type");
    }

    #[test]
    fn parse_tst_msg_valid() {
        let expected = ProtocolMessage {
            length: 16,
            id: 2,
            message_type: String::from("TST"),
            payload: String::from("test"),
        };
        let bytes: Vec<u8> = vec![
            0x00, 0x00, 0x00, 0x10, 0x00, 0x00, 0x00, 0x02, 0x54, 0x53, 0x54, 0x20, 0x74, 0x65,
            0x73, 0x74,
        ];

        let result = parse_message(expected.length, bytes);

        assert_eq!(result.unwrap(), expected);
    }

    #[test]
    fn parse_usr_msg_valid() {
        let expected = ProtocolMessage {
            length: 18,
            id: 3,
            message_type: String::from("USR"),
            payload: String::from("cookie"),
        };
        let bytes: Vec<u8> = vec![
            0x00, 0x00, 0x00, 0x12, 0x00, 0x00, 0x00, 0x03, 0x55, 0x53, 0x52, 0x20, 0x63, 0x6F,
            0x6F, 0x6B, 0x69, 0x65,
        ];

        let result = parse_message(expected.length, bytes);

        assert_eq!(result.unwrap(), expected);
    }

    #[test]
    fn parse_chat_msg_valid() {
        let expected = ProtocolMessage {
            length: 22,
            id: 4,
            message_type: String::from("MSG"),
            payload: String::from("general hi"),
        };
        let bytes: Vec<u8> = vec![
            0x00, 0x00, 0x00, 0x16, 0x00, 0x00, 0x00, 0x04, 0x4D, 0x53, 0x47, 0x20, 0x67, 0x65,
            0x6E, 0x65, 0x72, 0x61, 0x6C, 0x20, 0x68, 0x69,
        ];

        let result = parse_message(expected.length, bytes);

        assert_eq!(result.unwrap(), expected);
    }

    #[test]
    fn parse_msg_empty_payload() {
        let expected = ProtocolMessage {
            length: 12,
            id: 7,
            message_type: String::from("TST"),
            payload: String::from(""),
        };
        let bytes: Vec<u8> = vec![
            0x00, 0x00, 0x00, 0x0C, 0x00, 0x00, 0x00, 0x07, 0x54, 0x53, 0x54, 0x20,
        ]; // no payload
        let result = parse_message(expected.length, bytes);

        assert_eq!(result.unwrap(), expected);
    }

    #[test]
    fn parse_msg_invalid_payload() {
        let expected = MsgReadError {
            request_msg_id: Some(6),
            err: String::from(format!(
                "cannot convert payload bytes to string: invalid utf-8 sequence of 1 bytes from index 0",
            )),
        };
        let bytes: Vec<u8> = vec![
            0x00, 0x00, 0x00, 0x0D, 0x00, 0x00, 0x00, 0x06, 0x55, 0x53, 0x52, 0x20, 0xFF,
        ]; // last byte is invalid utf-8
        let result = parse_message(13, bytes);

        assert_eq!(result.err().unwrap(), expected);
    }
}
