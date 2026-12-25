use std::time::Duration;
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
    Met,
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
            MsgType::Met => "MET",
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
            "MET" => MsgType::Met,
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
        let msg = ProtocolMessage {
            id,
            message_type: msg_type,
            payload: payload.into(),
        };
        if msg.frame_len() > MAX_MSG_LENGTH {
            return Err(format!("message too long {}", msg.frame_len()));
        }
        Ok(msg)
    }

    pub fn frame_len(&self) -> usize {
        HEADER_LENGTH + self.payload.len()
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut msg_bytes = Vec::with_capacity(self.frame_len());
        msg_bytes.extend(&(self.frame_len() as u32).to_be_bytes());
        msg_bytes.extend(self.id.to_be_bytes());
        msg_bytes.extend(self.message_type.to_bytes());
        msg_bytes.extend(self.payload.as_bytes());
        msg_bytes
    }
}

pub const MAX_MSG_LENGTH: usize = 4096;
// Keep one extra byte so a truncated oversized datagram still fails the length check.
pub const UDP_RECV_BUFFER_SIZE: usize = MAX_MSG_LENGTH + 1;
pub const HEADER_LENGTH: usize = 12;

pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
pub const LIVENESS_TIMEOUT: Duration = Duration::from_secs(15);
pub const HEARTBEAT: ProtocolMessage = ProtocolMessage {
    message_type: MsgType::Tst,
    id: 0,
    payload: String::new(),
};

/// Sequence numbers wrap at u32::MAX. Only the next half of the range is newer.
pub fn is_newer(seq: u32, previous: u32) -> bool {
    (seq.wrapping_sub(previous) as i32) > 0
}

/// Parse one complete frame. The caller has already checked the length field.
pub fn parse_message(frame: &[u8]) -> Result<ProtocolMessage, MsgReadError> {
    if frame.len() < HEADER_LENGTH {
        return Err(MsgReadError {
            request_msg_id: None,
            err: "frame shorter than header".to_string(),
        });
    }
    let id = u32::from_be_bytes(frame[4..8].try_into().unwrap());

    let Some(message_type) = MsgType::from_bytes(&frame[8..12]) else {
        debug!("message type bytes: {:?}", &frame[8..12]);
        return Err(MsgReadError {
            request_msg_id: Some(id),
            err: "invalid message type".to_string(),
        });
    };

    // No trim here: the payload is exactly what the sender wrote.
    let payload = str::from_utf8(&frame[12..]).map_err(|e| MsgReadError {
        request_msg_id: Some(id),
        err: format!("cannot convert payload bytes to string: {e}"),
    })?;

    Ok(ProtocolMessage {
        id,
        message_type,
        payload: payload.to_owned(),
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
    parse_message(data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn msg_type_rejects_bad_bytes() {
        assert_eq!(MsgType::from_bytes(b"XYZ "), None, "unknown type");
        assert_eq!(
            MsgType::from_bytes(b"TSTX"),
            None,
            "missing space terminator"
        );
        assert_eq!(MsgType::from_bytes(b"tst "), None, "lowercase");
        assert_eq!(MsgType::from_bytes(b"TST"), None, "too short");
        assert_eq!(MsgType::from_bytes(b"TST  "), None, "too long");
        assert_eq!(MsgType::from_bytes(b""), None, "empty");
        assert_eq!(
            MsgType::from_bytes(&[0xFF, 0xFE, 0xFD, b' ']),
            None,
            "not UTF-8"
        );
    }

    #[test]
    fn msg_type_from_str_rejects_garbage() {
        assert!("".parse::<MsgType>().is_err());
        assert!("TS".parse::<MsgType>().is_err());
        assert!("TSTT".parse::<MsgType>().is_err());
        assert!("Tst".parse::<MsgType>().is_err());
    }

    #[test]
    fn enforces_max_length_boundary() {
        let max_payload = MAX_MSG_LENGTH - HEADER_LENGTH;

        let at_limit = ProtocolMessage::new(MsgType::Tst, 1, "a".repeat(max_payload));
        assert_eq!(at_limit.unwrap().frame_len(), MAX_MSG_LENGTH);

        let over = ProtocolMessage::new(MsgType::Tst, 1, "a".repeat(max_payload + 1));
        assert!(over.is_err());
    }

    #[test]
    fn to_bytes_layout_is_valid() {
        let m = ProtocolMessage::new(MsgType::Tst, 0x0102_0304, "test").unwrap();
        assert_eq!(
            m.to_bytes(),
            vec![
                0x00, 0x00, 0x00, 0x10, 0x01, 0x02, 0x03, 0x04, b'T', b'S', b'T', b' ', b't', b'e',
                b's', b't',
            ]
        );
    }

    fn raw_frame(length: u32, id: u32, type_bytes: &[u8; 4], payload: &[u8]) -> Vec<u8> {
        let mut v = Vec::new();
        v.extend(length.to_be_bytes());
        v.extend(id.to_be_bytes());
        v.extend(type_bytes);
        v.extend(payload);
        v
    }

    #[test]
    fn parse_message_reads_hand_built_frame() {
        let frame = raw_frame(18, 3, b"USR ", b"cookie");
        let m = parse_message(&frame).unwrap();
        assert_eq!(m.id, 3);
        assert_eq!(m.message_type, MsgType::Usr);
        assert_eq!(m.payload, "cookie");
        assert_eq!(m.frame_len(), 18);
    }

    #[test]
    fn parse_message_reports_unknown_type_with_request_id() {
        let err = parse_message(&raw_frame(12, 42, b"TSTX", b"")).unwrap_err();
        assert_eq!(err.request_msg_id, Some(42));
        assert_eq!(err.err, "invalid message type");
    }

    #[test]
    fn parse_message_rejects_invalid_utf8_payload() {
        let err = parse_message(&raw_frame(13, 6, b"USR ", &[0xFF])).unwrap_err();
        assert_eq!(err.request_msg_id, Some(6));
        assert!(
            err.err
                .starts_with("cannot convert payload bytes to string")
        );
    }

    #[test]
    fn datagram_rejects_empty_and_short_input() {
        for len in 0..HEADER_LENGTH {
            let data = vec![0u8; len];
            let err = parse_datagram(&data).unwrap_err();
            assert_eq!(err.err, "invalid datagram", "length {len}");
            assert_eq!(err.request_msg_id, None);
        }
    }

    #[test]
    fn datagram_rejects_oversize_input() {
        let len = MAX_MSG_LENGTH + 1;
        let data = raw_frame(len as u32, 1, b"TST ", &vec![b'a'; len - HEADER_LENGTH]);
        assert_eq!(data.len(), len);
        assert!(parse_datagram(&data).is_err());
    }

    #[test]
    fn datagram_rejects_length_field_larger_than_datagram() {
        let data = raw_frame(100, 1, b"TST ", b"abc");
        assert!(parse_datagram(&data).is_err());
    }

    #[test]
    fn datagram_rejects_length_field_smaller_than_datagram() {
        let data = raw_frame(13, 1, b"TST ", b"abc");
        assert!(parse_datagram(&data).is_err());
    }

    #[test]
    fn datagram_rejects_zero_and_huge_length_fields() {
        assert!(parse_datagram(&raw_frame(0, 1, b"TST ", b"")).is_err());
        assert!(parse_datagram(&raw_frame(u32::MAX, 1, b"TST ", b"")).is_err());
    }

    #[test]
    fn padded_payload_round_trips_unchanged() {
        for payload in ["hi hi   ", "  hi", " hi \n", "\n"] {
            let sent = ProtocolMessage::new(MsgType::Tst, 7, payload).unwrap();
            let bytes = sent.to_bytes();
            let header_len = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
            assert_eq!(header_len, bytes.len(), "payload {payload:?}");
            assert_eq!(parse_message(&bytes).unwrap(), sent);
        }
    }
}
