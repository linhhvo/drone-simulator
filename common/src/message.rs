use tracing::debug;

#[derive(Debug, PartialEq)]
pub struct MsgReadError {
    pub request_msg_id: Option<u32>,
    pub err: String,
}
#[derive(Debug, PartialEq, Clone, Copy)]
pub enum MsgType {
    Tst,
    Usr,
    Err,
    Msg,
    Met,
    Map,
    Obs,
    Tsk,
    Stt,
    Pos,
    Lst,
    Udp,
}

impl MsgType {
    pub fn as_str(&self) -> &'static str {
        match self {
            MsgType::Tst => "TST",
            MsgType::Usr => "USR",
            MsgType::Err => "ERR",
            MsgType::Msg => "MSG",
            MsgType::Met => "MET",
            MsgType::Map => "MAP",
            MsgType::Obs => "OBS",
            MsgType::Tsk => "TSK",
            MsgType::Stt => "STT",
            MsgType::Pos => "POS",
            MsgType::Lst => "LST",
            MsgType::Udp => "UDP",
        }
    }

    /// 3 letters and a space byte
    pub fn to_bytes(self) -> [u8; 4] {
        let b = self.as_str().as_bytes();
        [b[0], b[1], b[2], b' ']
    }

    /// Parse the 4 type bytes of a frame
    pub fn from_bytes(bytes: &[u8]) -> Option<MsgType> {
        let [a, b, c, b' '] = *<&[u8; 4]>::try_from(bytes).ok()? else {
            return None;
        };
        std::str::from_utf8(&[a, b, c]).ok()?.parse().ok()
    }
}

impl std::str::FromStr for MsgType {
    type Err = ();
    fn from_str(s: &str) -> Result<Self, ()> {
        Ok(match s {
            "TST" => MsgType::Tst,
            "USR" => MsgType::Usr,
            "ERR" => MsgType::Err,
            "MSG" => MsgType::Msg,
            "MET" => MsgType::Met,
            "MAP" => MsgType::Map,
            "OBS" => MsgType::Obs,
            "TSK" => MsgType::Tsk,
            "STT" => MsgType::Stt,
            "POS" => MsgType::Pos,
            "LST" => MsgType::Lst,
            "UDP" => MsgType::Udp,
            _ => return Err(()),
        })
    }
}

impl std::fmt::Display for MsgType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, PartialEq, Clone)]
pub struct ProtocolMessage {
    pub length: usize,
    pub id: u32,
    pub message_type: MsgType,
    pub payload: String,
}

impl ProtocolMessage {
    pub fn new(
        msg_type: MsgType,
        id: u32,
        payload: impl Into<String>,
    ) -> Result<ProtocolMessage, String> {
        let payload = payload.into();
        let length = HEADER_LENGTH + payload.len();
        if length > MAX_MSG_LENGTH {
            return Err(format!("message too long {}", length));
        }
        Ok(ProtocolMessage {
            length,
            id,
            message_type: msg_type,
            payload,
        })
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut msg_bytes: Vec<u8> = Vec::new();
        msg_bytes.extend(&(self.length as u32).to_be_bytes());
        msg_bytes.extend(self.id.to_be_bytes());
        msg_bytes.extend(self.message_type.to_bytes());
        msg_bytes.extend(self.payload.as_bytes());
        msg_bytes
    }
}

pub const MAX_MSG_LENGTH: usize = 4096;
pub const HEADER_LENGTH: usize = 12;

/// Deconstruct bytes buffer to message header components and validate content: length, ID, message type, payload.
/// Decode each component to corresponding readable types then returns a TcpMessage instance.
pub fn parse_message(length: usize, msg_buf: Vec<u8>) -> Result<ProtocolMessage, MsgReadError> {
    let id = u32::from_be_bytes(msg_buf[4..8].try_into().unwrap());

    let msg_type = match MsgType::from_bytes(&msg_buf[8..12]) {
        Some(t) => t,
        None => {
            debug!("message type bytes: {:?}", &msg_buf[8..12]);
            return Err(MsgReadError {
                request_msg_id: Some(id),
                err: "invalid message type".to_string(),
            });
        }
    };

    let payload = match str::from_utf8(&msg_buf[12..length]) {
        Ok(p) => p.trim(),
        Err(e) => {
            return Err(MsgReadError {
                request_msg_id: Some(id),
                err: format!("cannot convert payload bytes to string: {}", e),
            });
        }
    };

    Ok(ProtocolMessage {
        length,
        id,
        message_type: msg_type,
        payload: String::from(payload),
    })
}

/// Validate and parse one complete UDP datagram
pub fn parse_datagram(data: &[u8]) -> Result<ProtocolMessage, MsgReadError> {
    let length = data
        .get(..4)
        .map(|b| u32::from_be_bytes(b.try_into().unwrap()) as usize);

    if !(HEADER_LENGTH..=MAX_MSG_LENGTH).contains(&data.len()) || length != Some(data.len()) {
        return Err(MsgReadError {
            request_msg_id: None,
            err: "invalid datagram".to_string(),
        });
    }
    parse_message(data.len(), data.to_vec())
}
