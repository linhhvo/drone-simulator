use std::{collections::HashMap, io::Write};

use mio::{Token, net::TcpStream};

use crate::client::Client;

pub struct TcpMessage {
    pub length: usize,
    pub id: u32,
    pub message_type: String,
    pub payload: String,
}

pub struct MsgReadError {
    pub request_msg_id: Option<u32>,
    pub err: String,
}

const VALID_MSG_TYPES: [&str; 4] = ["TST", "USR", "ERR", "MSG"];

impl TcpMessage {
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
) -> Result<TcpMessage, &str> {
    let length = 12 + msg_payload.len();

    let id = msg_id.unwrap_or_else(|| stdrandom::random_u32());

    if !VALID_MSG_TYPES.contains(&msg_type) {
        return Err("invalid message type");
    };

    return Ok(TcpMessage {
        length,
        id,
        message_type: msg_type.to_uppercase(),
        payload: msg_payload,
    });
}

pub fn read_message(readn: usize, msg_buf: [u8; 160]) -> Result<TcpMessage, MsgReadError> {
    let length = u32::from_be_bytes(msg_buf[0..4].try_into().unwrap()) as usize;
    if readn != length || readn < 12 {
        println!("readn = {readn} -- length == {length}");
        return Err(MsgReadError {
            request_msg_id: None,
            err: String::from("invalid message length"),
        });
    }

    let id = u32::from_be_bytes(msg_buf[4..8].try_into().unwrap());

    let msg_type = match str::from_utf8(&msg_buf[8..11]) {
        Ok(t) => t.to_uppercase(),
        Err(e) => {
            return Err(MsgReadError {
                request_msg_id: Some(id),
                err: String::from(format!(
                    "cannot convert message type bytes to string: {}",
                    e
                )),
            });
            // return Err(Error::new(
            //     ErrorKind::InvalidData,
            //     format!("cannot convert message type bytes to string: {}", e),
            // ));
        }
    };
    if !VALID_MSG_TYPES.contains(&msg_type.as_str()) {
        // return Err(Error::new(ErrorKind::InvalidData, "invalid message type"));
        return Err(MsgReadError {
            request_msg_id: Some(id),
            err: String::from("invalid message type"),
        });
    }

    let payload = match str::from_utf8(&msg_buf[12..readn]) {
        Ok(p) => p.trim(),
        Err(e) => {
            return Err(MsgReadError {
                request_msg_id: Some(id),
                err: String::from(format!("cannot convert payload bytes to string: {}", e)),
            });
            // return Err(Error::new(
            //     ErrorKind::InvalidData,
            //     format!("cannot convert payload bytes to string: {}", e),
            // ));
        }
    };

    return Ok(TcpMessage {
        length,
        id,
        message_type: String::from(msg_type),
        payload: String::from(payload),
    });
}

pub fn write_message(
    clients: &mut HashMap<Token, Client>,
    token: Token,
    msg: TcpMessage,
) -> Result<(), String> {
    if let Some(c) = clients.get_mut(&token) {
        if let Err(e) = c.socket().write_all(&msg.to_bytes()) {
            return Err(format!(
                "Error writing to client {}: {}",
                c.address().to_string(),
                e
            ));
        }
        Ok(())
    } else {
        Err(String::from("token doesn't match any client"))
    }
}
