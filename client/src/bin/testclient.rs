use clap::Parser;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

use std::io::{self, Error};
use std::ptr::read;
use std::str::from_utf8;
use std::thread::sleep;
use std::time::Duration;
use std::{
    io::{Read, Write},
    net::TcpStream,
};

#[derive(Parser, Debug)]
#[command(version, about, long_about=None)]
struct Args {
    #[arg(short, long, default_value = "0.0.0.0")]
    address: String,

    #[arg(short, long, default_value_t = 2000)]
    port: u16,

    #[arg(short, long)]
    username: String,
}

#[derive(Debug, PartialEq, Clone)]
pub struct ProtocolMessage {
    pub length: usize,
    pub id: u32,
    pub message_type: String,
    pub payload: String,
}

pub const MAX_MSG_LENGTH: usize = 160;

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

fn parse_message(socket: &mut TcpStream) -> io::Result<ProtocolMessage> {
    let mut len_buf = [0u8; 4];
    socket.read_exact(&mut len_buf).map_err(|e| {
        if matches!(
            e.kind(),
            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
        ) {
            Error::new(
                io::ErrorKind::TimedOut,
                "timed out waiting for the server's reply",
            )
        } else {
            e
        }
    })?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if !(12..=MAX_MSG_LENGTH).contains(&len) {
        return Err(Error::new(
            io::ErrorKind::InvalidData,
            "invalid frame length",
        ));
    }

    let mut rest = vec![0u8; len - 4];
    socket.read_exact(&mut rest)?;

    let id = u32::from_be_bytes(rest[0..4].try_into().unwrap());
    let msg_type = from_utf8(&rest[4..8]).map_err(|e| Error::new(io::ErrorKind::InvalidData, e))?;
    let payload = from_utf8(&rest[8..]).map_err(|e| Error::new(io::ErrorKind::InvalidData, e))?;

    Ok(ProtocolMessage {
        length: len,
        id,
        message_type: msg_type.trim().to_string(),
        payload: payload.to_string(),
    })
}

/// Assert that no reply is waiting, without consuming any bytes.
fn assert_no_reply(socket: &mut TcpStream) -> io::Result<()> {
    let old = socket.read_timeout()?;
    socket.set_read_timeout(Some(Duration::from_millis(200)))?;
    let mut b = [0u8; 1];
    let result = socket.peek(&mut b);
    socket.set_read_timeout(old)?;
    match result {
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
            ) =>
        {
            info!("no response after first half");
            Ok(())
        }
        other => panic!("expected no reply yet, got {other:?}"),
    }
}

fn main() -> io::Result<()> {
    // set up tracing for logging
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();

    let args = Args::parse();
    let address = format!("{}:{}", args.address, args.port);
    let username = args.username;

    let mut socket = TcpStream::connect(&address)?;

    println!("\n---- Testing valid sequences ----\n");

    let valid_messages: Vec<ProtocolMessage> = vec![
        ProtocolMessage {
            length: 16,
            id: 1,
            message_type: "TST".to_string(),
            payload: "test".to_string(),
        },
        ProtocolMessage {
            length: 12 + username.len(),
            id: 2,
            message_type: "USR".to_string(),
            payload: username.to_string(),
        },
        ProtocolMessage {
            length: 12,
            id: 3,
            message_type: "TST".to_string(),
            payload: "".to_string(),
        },
    ];

    for expected in valid_messages {
        socket.write_all(&expected.to_bytes())?;
        info!("write message {:?}", expected);

        let response = parse_message(&mut socket)?;
        assert_eq!(response, expected);
        info!("received response {:?}", response);
    }

    let valid_chat_msg = ProtocolMessage {
        length: 30,
        id: 4,
        message_type: "MSG".to_string(),
        payload: "general hello chat".to_string(),
    };
    let expected = ProtocolMessage {
        length: 31 + username.len(),
        id: 4,
        message_type: "MSG".to_string(),
        payload: format!("{} general hello chat", username),
    };

    socket.write_all(&valid_chat_msg.to_bytes())?;
    info!("write message {:?}", valid_chat_msg);

    let response = parse_message(&mut socket)?;
    assert_eq!(response.length, expected.length);
    assert_eq!(response.message_type, expected.message_type);
    assert_eq!(response.payload, expected.payload);
    info!("received response {:?}", response);

    println!("\n---- Testing MET message ----\n");
    let met_msg = ProtocolMessage {
        length: 12,
        id: 5,
        message_type: "MET".to_string(),
        payload: "".to_string(),
    };

    socket.write_all(&met_msg.to_bytes())?;
    info!("write message {:?}", met_msg);

    let response = parse_message(&mut socket)?;
    info!("received response {:?}", response);

    // test sending partial messages
    println!("\n---- Testing partial messages ----\n");

    let bytes = valid_chat_msg.to_bytes();
    socket.write_all(&bytes[..15])?;
    sleep(Duration::from_millis(50));
    info!("write first half of the message");
    assert_no_reply(&mut socket)?;
    socket.write_all(&bytes[15..])?;
    info!("write second half of the message");

    let response = parse_message(&mut socket)?;
    assert_eq!(response.length, expected.length);
    assert_eq!(response.message_type, expected.message_type);
    assert_eq!(response.payload, expected.payload);
    info!("received response {:?}", response);

    drop(socket);

    // test with invalid messages that should respond with ERR message
    println!("\n---- Testing invalid sequences ----\n");

    socket = TcpStream::connect(&address)?;

    let invalid_messages: Vec<ProtocolMessage> = vec![
        // send MSG before register user
        ProtocolMessage {
            length: 30,
            id: 6,
            message_type: "MSG".to_string(),
            payload: "general hello chat".to_string(),
        },
        // username empty
        ProtocolMessage {
            length: 12,
            id: 7,
            message_type: "USR".to_string(),
            payload: "".to_string(),
        },
        // MSG payload is combined -- expect wrong channel error
        ProtocolMessage {
            length: 24,
            id: 8,
            message_type: "MSG".to_string(),
            payload: "generalhello".to_string(),
        },
    ];

    for sequence in invalid_messages {
        socket.write_all(&sequence.to_bytes())?;
        info!("write message {:?}", sequence);

        let response = parse_message(&mut socket)?;
        info!("received response {:?}", response);
        assert_eq!(response.message_type, "ERR");
        assert_eq!(response.id, sequence.id);
    }

    drop(socket);

    // test with invalid messages that should drop the connection
    println!("\n---- Testing sequences that server should drop connection ----\n");

    socket = TcpStream::connect(&address)?;

    let invalid_len_message = ProtocolMessage {
        length: 2,
        id: 9,
        message_type: "TST".to_string(),
        payload: "test".to_string(),
    };

    socket.write_all(&invalid_len_message.to_bytes())?;
    info!("write message {:?}", invalid_len_message);

    let response = parse_message(&mut socket)?;
    info!("received response {:?}", response);
    // assert_eq!(m.message_type, "ERR");

    let mut buf = [0u8; 16];
    match socket.read(&mut buf) {
        Ok(0) => info!("server closed the connection"),
        Err(e) if e.kind() == io::ErrorKind::ConnectionReset => {
            info!("server closed the connection")
        }
        other => panic!("expected the server to close the connection, got {other:?}"),
    }

    socket = TcpStream::connect(&address)?;

    let invalid_type_message = ProtocolMessage {
        length: 16,
        id: 10,
        message_type: "CAT".to_string(),
        payload: "test".to_string(),
    };

    socket.write_all(&invalid_type_message.to_bytes())?;
    info!("write message {:?}", invalid_type_message);

    let response = parse_message(&mut socket)?;
    info!("received response {:?}", response);

    match socket.read(&mut buf) {
        Ok(0) => info!("server closed the connection"),
        Err(e) if e.kind() == io::ErrorKind::ConnectionReset => {
            info!("server closed the connection")
        }
        other => panic!("expected the server to close the connection, got {other:?}"),
    }

    println!("\n----All test passed----");
    Ok(())
}
