use std::io::Write;

use tracing::debug;

use crate::client::Client;

#[derive(Debug, PartialEq)]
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

const VALID_MSG_TYPES: [&str; 5] = ["TST ", "USR ", "ERR ", "MSG ", "MET "];
pub const MAX_MSG_LENGTH: usize = 4096;

impl ProtocolMessage {
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut msg_bytes: Vec<u8> = Vec::new();
        msg_bytes.extend(&(self.length as u32).to_be_bytes());
        msg_bytes.extend(self.id.to_be_bytes());
        msg_bytes.extend(format!("{} ", self.message_type).as_bytes());
        msg_bytes.extend(self.payload.as_bytes());
        return msg_bytes;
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

    return Ok(ProtocolMessage {
        length,
        id,
        message_type: msg_type.to_uppercase(),
        payload: msg_payload,
    });
}

/// Deconstruct bytes buffer to message header components and validate content: length, ID, message type, payload.
/// Decode each component to corresponding readable types then returns a TcpMessage instance.
pub fn parse_message(msg_buf: Vec<u8>) -> Result<ProtocolMessage, MsgReadError> {
    let readn = msg_buf.len();
    if readn < 12 {
        return Err(MsgReadError {
            request_msg_id: None,
            err: String::from("invalid message length"),
        });
    }

    let length = u32::from_be_bytes(msg_buf[0..4].try_into().unwrap()) as usize;
    if length != readn {
        return Err(MsgReadError {
            request_msg_id: None,
            err: String::from("invalid message length"),
        });
    }

    let id = u32::from_be_bytes(msg_buf[4..8].try_into().unwrap());

    let msg_type = match str::from_utf8(&msg_buf[8..12]) {
        Ok(t) => t,
        Err(e) => {
            debug!("message type bytes: {:?}", &msg_buf[8..12]);
            return Err(MsgReadError {
                request_msg_id: Some(id),
                err: String::from(format!(
                    "cannot convert message type bytes to string: {}",
                    e
                )),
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

    return Ok(ProtocolMessage {
        length,
        id,
        message_type: String::from(msg_type.trim()),
        payload: String::from(payload),
    });
}

pub fn write_message(client: &mut Client, msg: ProtocolMessage) -> Result<(), String> {
    debug!(
        client = client.address().to_string(),
        msg_id = msg.id,
        msg_length = msg.length,
        msg_type = msg.message_type,
        "writing message",
    );
    return client
        .socket()
        .write_all(&msg.to_bytes())
        .map_err(|e| e.to_string());
}

/// Build ERR-type message and write to client stream.
/// Returns Ok() if write is successful. Returns Err() if either build or write operation fails.
pub fn send_err_message(
    client: &mut Client,
    msg_id: Option<u32>,
    payload: String,
) -> Result<(), String> {
    let m = build_message("ERR", msg_id, payload)?;
    return write_message(client, m);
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

        let result = parse_message(bytes);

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

        let result = parse_message(bytes);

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

        let result = parse_message(bytes);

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
        let result = parse_message(bytes);

        assert_eq!(result.unwrap(), expected);
    }

    #[test]
    fn parse_msg_invalid_length() {
        let expected = MsgReadError {
            request_msg_id: None,
            err: String::from("invalid message length"),
        };
        let bytes: Vec<u8> = vec![
            0x00, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00, 0x05, 0x54, 0x53, 0x54, 0x20,
        ]; //message length is only 8
        let result = parse_message(bytes);

        assert_eq!(result.err().unwrap(), expected);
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
        let result = parse_message(bytes);

        assert_eq!(result.err().unwrap(), expected);
    }
}
