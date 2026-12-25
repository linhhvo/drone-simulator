use std::{collections::HashMap, io, path::PathBuf, sync::Arc, time::Duration};

use clap::Parser;
use common::{
    COORD_USERNAME, SUPERVISOR_USERNAME,
    message::{HEARTBEAT, MsgType, ProtocolMessage},
    payload::{PosPayload, UsrReply},
};
use tokio::{
    io::AsyncWriteExt,
    net::TcpStream,
    sync::mpsc::{Sender, UnboundedReceiver},
    time::{MissedTickBehavior, interval, sleep, timeout},
};
use tokio_rustls::{
    TlsConnector,
    rustls::{ClientConfig, crypto::ring, pki_types::ServerName},
};
use tracing::{debug, info, warn};

use crate::{
    connection::{
        DEFAULT_ADDR, DEFAULT_CERT_PATH, heartbeat_timer, host_of, load_root_store, read_message,
        read_session_message, send_command, write_message,
    },
    udp::{REGISTER_RETRY_INTERVAL, UdpChannel, accept_sequence},
};

const UDP_REFRESH_INTERVAL: Duration = Duration::from_secs(10);
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);
const REGISTRATION_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug)]
pub enum SessionError {
    Retryable(String),
    Fatal(String),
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
    Message(ProtocolMessage),
    Disconnected(SessionError),
}

pub type Command = (MsgType, String);

#[derive(Clone, Parser)]
#[command(version)]
pub struct Args {
    #[arg(short, long, value_name = "USERNAME")]
    pub username: String,
    #[arg(value_name = "HOST:PORT", default_value = DEFAULT_ADDR)]
    pub addr: String,
    #[arg(short, long, value_name = "PATH", default_value = DEFAULT_CERT_PATH)]
    pub cert: PathBuf,
}

pub async fn connect_tls(
    args: &Args,
) -> Result<tokio_rustls::client::TlsStream<TcpStream>, SessionError> {
    // Trust only the given root CA, and verify the server's certificate against it.
    let roots = load_root_store(&args.cert).map_err(SessionError::Fatal)?;
    let tls_config = ClientConfig::builder_with_provider(Arc::new(ring::default_provider()))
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

pub(crate) fn registration_reply(msg: &ProtocolMessage) -> Result<UsrReply, SessionError> {
    if msg.message_type != MsgType::Usr {
        return Err(SessionError::Fatal("Expected registration reply".into()));
    }
    msg.payload
        .parse()
        .map_err(|_| SessionError::Fatal("Invalid registration reply".into()))
}

/// Finish registration before accepting commands or using the UDP credentials.
pub async fn register(
    tls: &mut tokio_rustls::client::TlsStream<TcpStream>,
    username: &str,
) -> Result<(ProtocolMessage, UsrReply), SessionError> {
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
    let reply = registration_reply(&msg)?;
    let role = matches!(username, COORD_USERNAME | SUPERVISOR_USERNAME);
    if reply.username != username || (reply.drone_id == 0) != role {
        return Err(SessionError::Fatal(
            "Unexpected registration identity".into(),
        ));
    }
    Ok((msg, reply))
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

    let Some((kind, name)) = cmd_rx.recv().await else {
        return Ok(());
    };
    if kind != MsgType::Usr || name.trim() != args.username.trim() {
        return Err(SessionError::Fatal(
            "Expected a matching registration request".into(),
        ));
    }
    let (msg, reply) = tokio::select! {
        _ = event_tx.closed() => return Ok(()),
        result = register(&mut tls, &name) => result?,
    };
    if event_tx.send(NetworkEvent::Message(msg)).await.is_err() {
        return Ok(());
    }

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
            if event_tx.send(NetworkEvent::Message(m)).await.is_err() {
                break;
            }
        }
        Ok::<(), SessionError>(())
    };
    tokio::pin!(reader);

    let mut udp_acked = false;
    let mut pos_seq: u32 = 0;
    let mut last_pos_seq: HashMap<u32, u32> = HashMap::new();
    let mut last_register = tokio::time::Instant::now();
    let mut register_timer = interval(REGISTER_RETRY_INTERVAL);
    register_timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut heartbeat = heartbeat_timer();
    loop {
        tokio::select! {
            _ = heartbeat.tick() => write_message(&mut write_half, &HEARTBEAT).await?,
            cmd = cmd_rx.recv() => match cmd {
                // POS goes over UDP once registration is acked, otherwise over TCP
                Some((MsgType::Pos, p)) if udp_acked => {
                    pos_seq = pos_seq.wrapping_add(1);
                    if let Err(e) = udp.send_pos(pos_seq, p).await {
                        debug!("udp POS send failed: {e}"); // it's ok to drop
                    }
                }
                Some((t, p)) => send_command(&mut write_half, t, p).await?,
                None => break,
            },

            // Retry until acknowledged, then refresh the UDP registration.
            _ = register_timer.tick() => {
                if !udp_acked || last_register.elapsed() >= UDP_REFRESH_INTERVAL {
                    last_register = tokio::time::Instant::now();
                    if let Err(e) = udp.register(udp_token).await {
                        debug!("udp register failed: {e}");
                    }
                }
            }

            udp_msg = udp.recv() => match udp_msg {
                Ok(Some(m)) => match m.message_type {
                    MsgType::Udp if m.payload.parse() == Ok(udp_token) => {
                        if !udp_acked {
                            info!("UDP channel established");
                        }
                        udp_acked = true;
                    }
                    MsgType::Pos => {
                        // The supervisor orders both transports together and forgets departing IDs.
                        if args.username == SUPERVISOR_USERNAME ||
                            m.payload.parse::<PosPayload>().is_ok_and(|p| accept_sequence(&mut last_pos_seq, p.drone_id, m.id))
                        {
                            event_tx.try_send(NetworkEvent::Message(m)).ok();
                        }
                    }
                    _ => {}
                },
                Ok(None) => debug!("ignoring invalid udp datagram"),
                Err(e) => {
                    warn!("udp recv failed: {e}");
                    sleep(Duration::from_millis(100)).await;
                }
            },

            res = &mut reader => {
                res?;
                break;
            }
        }
    }
    let _ = write_half.shutdown().await;
    Ok(())
}

pub async fn run_network(
    args: Args,
    cmd_rx: UnboundedReceiver<Command>,
    event_tx: Sender<NetworkEvent>,
) {
    let reason = match connect_and_transmit(args, cmd_rx, &event_tx).await {
        Ok(()) => SessionError::Retryable("connection closed".into()),
        Err(e) => e,
    };

    event_tx.send(NetworkEvent::Disconnected(reason)).await.ok();
}
