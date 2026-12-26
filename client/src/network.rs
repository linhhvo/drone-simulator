use std::{fmt, io, path::PathBuf, sync::Arc, time::Duration};

use clap::Parser;
use common::{
    COORD_USERNAME, SUPERVISOR_USERNAME,
    message::{HEARTBEAT, MsgType, ProtocolMessage, SHUTDOWN_TIMEOUT, UDP_ENDPOINT_TIMEOUT},
    payload::UsrReply,
};
use tokio::{
    io::AsyncWriteExt,
    net::TcpStream,
    sync::mpsc::{Sender, UnboundedReceiver},
    time::{Instant, MissedTickBehavior, interval, sleep, timeout},
};
use tokio_rustls::{
    TlsConnector,
    rustls::{ClientConfig, crypto::aws_lc_rs, pki_types::ServerName},
};
use tracing::{debug, info, warn};

use crate::{
    connection::{
        DEFAULT_ADDR, DEFAULT_CERT_PATH, heartbeat_timer, host_of, load_root_store, read_message,
        read_session_message, send_command, write_message,
    },
    udp::{REGISTER_RETRY_INTERVAL, UdpChannel},
};

const UDP_REFRESH_INTERVAL: Duration = Duration::from_secs(10);
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);
const REGISTRATION_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug)]
pub enum SessionError {
    Closed,
    Retryable(String),
    Fatal(String),
}

impl fmt::Display for SessionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Closed => "Server closed the connection.",
            Self::Retryable(reason) | Self::Fatal(reason) => reason,
        })
    }
}

impl From<io::Error> for SessionError {
    fn from(error: io::Error) -> Self {
        use io::ErrorKind::*;
        match error.kind() {
            ConnectionRefused | ConnectionReset | ConnectionAborted | NotConnected | BrokenPipe
            | UnexpectedEof | TimedOut | Interrupted | NetworkDown | NetworkUnreachable
            | HostUnreachable | AddrNotAvailable => Self::Retryable(error.to_string()),
            _ => Self::Fatal(error.to_string()),
        }
    }
}

pub enum NetworkEvent {
    Registered(u32),
    Message(ProtocolMessage),
    Disconnected(SessionError),
}

pub type Command = (MsgType, String);

#[derive(Clone, Parser)]
#[command(version)]
pub struct ConnectionArgs {
    #[arg(value_name = "HOST:PORT", default_value = DEFAULT_ADDR)]
    addr: String,
    #[arg(short, long, value_name = "PATH", default_value = DEFAULT_CERT_PATH)]
    cert: PathBuf,
}

impl ConnectionArgs {
    pub fn with_username(self, username: impl Into<String>) -> Args {
        Args {
            username: username.into(),
            addr: self.addr,
            cert: self.cert,
        }
    }
}

#[derive(Clone)]
pub struct Args {
    pub username: String,
    pub addr: String,
    pub cert: PathBuf,
}

pub async fn connect_tls(
    args: &Args,
) -> Result<tokio_rustls::client::TlsStream<TcpStream>, SessionError> {
    let roots = load_root_store(&args.cert).map_err(SessionError::Fatal)?;
    let tls_config = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| SessionError::Fatal(e.to_string()))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = TlsConnector::from(Arc::new(tls_config));

    let host = host_of(&args.addr).map_err(SessionError::Fatal)?;
    let server_name = ServerName::try_from(host.to_string())
        .map_err(|e| SessionError::Fatal(format!("invalid server name '{host}': {e}")))?;

    let connect = async {
        let tcp = TcpStream::connect(&args.addr).await?;
        connector.connect(server_name, tcp).await
    };
    Ok(timeout(CONNECTION_TIMEOUT, connect)
        .await
        .map_err(|_| SessionError::Retryable(format!("connection to {} timed out", args.addr)))??)
}

pub async fn register(
    tls: &mut tokio_rustls::client::TlsStream<TcpStream>,
    username: &str,
) -> Result<UsrReply, SessionError> {
    let username = username.trim();
    let request = ProtocolMessage::new(MsgType::Usr, stdrandom::random_u32(), username)
        .map_err(SessionError::Fatal)?;
    let msg = timeout(REGISTRATION_TIMEOUT, async {
        tls.write_all(&request.to_bytes()).await?;
        read_message(tls).await
    })
    .await
    .map_err(|_| SessionError::Retryable("registration timed out".into()))??
    .ok_or_else(|| SessionError::Retryable("connection closed during registration".into()))?;

    if msg.id != request.id {
        return Err(SessionError::Fatal(
            "Unexpected registration reply ID".into(),
        ));
    }
    if msg.message_type == MsgType::Err {
        return Err(SessionError::Fatal(format!(
            "Registration failed: {}",
            msg.payload
        )));
    }
    if msg.message_type != MsgType::Usr {
        return Err(SessionError::Fatal("Expected registration reply".into()));
    }
    let reply = msg
        .payload
        .parse::<UsrReply>()
        .map_err(|_| SessionError::Fatal("Invalid registration reply".into()))?;
    let role = matches!(username, COORD_USERNAME | SUPERVISOR_USERNAME);
    if reply.username != username || (reply.drone_id == 0) != role {
        return Err(SessionError::Fatal(
            "Unexpected registration identity".into(),
        ));
    }
    info!(
        drone_id = reply.drone_id,
        "[USR  id={}] registered as '{username}'", msg.id
    );
    Ok(reply)
}

async fn connect_and_transmit(
    args: Args,
    mut cmd_rx: UnboundedReceiver<Command>,
    event_tx: &Sender<NetworkEvent>,
) -> Result<(), SessionError> {
    let mut tls = tokio::select! {
        _ = event_tx.closed() => return Ok(()),
        result = connect_tls(&args) => result?,
    };
    info!(
        "Connected to {} over TLS (root CA: {})",
        args.addr,
        args.cert.display()
    );

    let reply = tokio::select! {
        _ = event_tx.closed() => return Ok(()),
        result = register(&mut tls, &args.username) => result?,
    };
    if event_tx
        .send(NetworkEvent::Registered(reply.drone_id))
        .await
        .is_err()
    {
        return Ok(());
    }

    let supervisor = reply.username == SUPERVISOR_USERNAME;
    let udp_token = reply.udp_token;
    let udp = UdpChannel::connect(tls.get_ref().0.peer_addr()?).await?;
    let (mut read_half, mut write_half) = tokio::io::split(tls);

    // Keep partial TCP reads alive across select iterations.
    let reader = async {
        while let Some(m) = read_session_message(&mut read_half).await? {
            if m.message_type == MsgType::Usr {
                return Err(SessionError::Fatal(
                    "Unexpected second registration reply".into(),
                ));
            }
            if m.message_type == MsgType::Pos && !supervisor {
                continue;
            }
            if event_tx.send(NetworkEvent::Message(m)).await.is_err() {
                return Ok(());
            }
        }
        Err(SessionError::Closed)
    };
    tokio::pin!(reader);

    let mut udp_valid_until = Instant::now();
    let mut pos_seq: u32 = 0;
    let mut register_timer = interval(REGISTER_RETRY_INTERVAL);
    register_timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut heartbeat = heartbeat_timer();
    let result = loop {
        tokio::select! {
            _ = heartbeat.tick() => write_message(&mut write_half, &HEARTBEAT).await?,
            cmd = cmd_rx.recv() => match cmd {
                Some((MsgType::Pos, p)) if Instant::now() < udp_valid_until => {
                    pos_seq = pos_seq.wrapping_add(1);
                    if let Err(e) = udp.send_pos(pos_seq, p).await {
                        debug!("udp POS send failed: {e}");
                    }
                }
                Some((t, p)) => send_command(&mut write_half, t, p).await?,
                None => break Ok(()),
            },

            _ = register_timer.tick() => {
                if let Err(e) = udp.register(udp_token).await {
                    debug!("udp register failed: {e}");
                }
            }

            udp_msg = udp.recv() => match udp_msg {
                Ok(Some(m)) => match m.message_type {
                    MsgType::Udp if m.payload.parse() == Ok(udp_token) => {
                        let now = Instant::now();
                        if now >= udp_valid_until {
                            info!("UDP channel established");
                        }
                        udp_valid_until = now + UDP_ENDPOINT_TIMEOUT;
                        register_timer.reset_after(UDP_REFRESH_INTERVAL);
                    }
                    MsgType::Pos if supervisor => {
                        event_tx.try_send(NetworkEvent::Message(m)).ok();
                    }
                    _ => {}
                },
                Ok(None) => debug!("ignoring invalid udp datagram"),
                Err(e) => {
                    warn!("udp recv failed: {e}");
                    sleep(Duration::from_millis(100)).await;
                }
            },

            res = &mut reader => break res,
        }
    };
    let _ = timeout(SHUTDOWN_TIMEOUT, write_half.shutdown()).await;
    result
}

pub async fn run_network(
    args: Args,
    cmd_rx: UnboundedReceiver<Command>,
    event_tx: Sender<NetworkEvent>,
) {
    if let Err(reason) = connect_and_transmit(args, cmd_rx, &event_tx).await {
        event_tx.send(NetworkEvent::Disconnected(reason)).await.ok();
    }
}
