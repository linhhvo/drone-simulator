use std::{
    collections::HashMap,
    error::Error,
    io,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use clap::Parser;
use common::{
    message::{HEADER_LENGTH, MAX_MSG_LENGTH, MsgType, ProtocolMessage, parse_message},
    payload::{PosPayload, UsrReply},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::mpsc::{Sender, UnboundedReceiver, unbounded_channel},
    time::{MissedTickBehavior, interval, sleep},
};
use tokio_rustls::{
    TlsConnector,
    rustls::{
        ClientConfig, RootCertStore,
        crypto::ring,
        pki_types::{CertificateDer, ServerName, pem::PemObject},
    },
};
use tracing::{debug, info, warn};

use crate::udp::{REGISTER_RETRY_INTERVAL, UdpChannel, is_newer};

const DEFAULT_ADDR: &str = "localhost:2000";
const DEFAULT_CERT_PATH: &str = "./cert/local_rootCA.crt";

pub enum NetworkEvent {
    Message(ProtocolMessage),
    Disconnected(String),
}

pub type Command = (MsgType, String);

#[derive(Parser)]
#[command(version)]
pub struct Args {
    #[arg(short, long, value_name = "USERNAME")]
    pub username: String,
    #[arg(value_name = "HOST:PORT", default_value = DEFAULT_ADDR)]
    pub addr: String,
    #[arg(short, long, value_name = "PATH", default_value = DEFAULT_CERT_PATH)]
    pub cert: PathBuf,
}

/// Load the PEM root CA certificate(s) at `path` into a trust store.
fn load_root_store(path: &Path) -> Result<RootCertStore, String> {
    let certs = CertificateDer::pem_file_iter(path)
        .map_err(|e| format!("cannot read root CA file {}: {e}", path.display()))?;

    let mut roots = RootCertStore::empty();
    for cert in certs {
        let cert = cert.map_err(|e| format!("invalid PEM in {}: {e}", path.display()))?;
        roots
            .add(cert)
            .map_err(|e| format!("invalid root CA certificate in {}: {e}", path.display()))?;
    }

    if roots.is_empty() {
        return Err(format!("no certificates found in {}", path.display()));
    }
    Ok(roots)
}

/// Host part of `<host>:<port>`, used as the TLS server name
fn host_of(addr: &str) -> Result<&str, String> {
    let (host, _port) = addr
        .rsplit_once(':')
        .ok_or_else(|| format!("invalid address '{addr}', expected <host>:<port>"))?;
    Ok(host.trim_start_matches('[').trim_end_matches(']'))
}

/// Read one complete frame from the server.
/// Returns `Ok(None)` if the server closed the connection between messages.
async fn read_message<R: AsyncRead + Unpin>(reader: &mut R) -> io::Result<Option<ProtocolMessage>> {
    let mut len_buf = [0u8; 4];

    // First byte: end-of-stream here means the server closed the connection.
    // A server that drops the socket without a TLS close_notify shows up as
    // UnexpectedEof; between messages that is still just a disconnect.
    match reader.read(&mut len_buf[..1]).await {
        Ok(0) => return Ok(None),
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    reader.read_exact(&mut len_buf[1..]).await?;

    let length = u32::from_be_bytes(len_buf) as usize;
    if !(HEADER_LENGTH..=MAX_MSG_LENGTH).contains(&length) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("server sent invalid message length: {length}"),
        ));
    }

    let mut buf = vec![0u8; length];
    buf[..4].copy_from_slice(&len_buf);
    reader.read_exact(&mut buf[4..]).await?;

    parse_message(length, buf)
        .map(Some)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.err))
}

async fn connect_and_transmit(
    args: Args,
    mut cmd_rx: UnboundedReceiver<Command>,
    event_tx: &Sender<NetworkEvent>,
) -> Result<(), Box<dyn Error>> {
    // Trust only the given root CA, and verify the server's certificate against it.
    let roots = load_root_store(&args.cert)?;
    let tls_config = ClientConfig::builder_with_provider(Arc::new(ring::default_provider()))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = TlsConnector::from(Arc::new(tls_config));

    let host = host_of(&args.addr)?;
    let server_name = ServerName::try_from(host.to_string())
        .map_err(|e| format!("invalid server name '{host}': {e}"))?;

    let tcp = TcpStream::connect(&args.addr)
        .await
        .map_err(|e| format!("Failed to connect to {}: {e}", args.addr))?;

    let server_addr = tcp.peer_addr()?;

    let tls = connector
        .connect(server_name, tcp)
        .await
        .map_err(|e| format!("TLS handshake with {} failed: {e}", args.addr))?;
    info!(
        "Connected to {} over TLS (root CA: {})",
        args.addr,
        args.cert.display()
    );

    let udp = UdpChannel::connect(server_addr).await?;

    let (mut read_half, mut write_half) = tokio::io::split(tls);

    // The TCP reader hands the UDP token (from the USR reply) to the main loop.
    let (token_tx, mut token_rx) = unbounded_channel::<u64>();

    let tx = event_tx.clone();
    let mut reader = tokio::spawn(async move {
        loop {
            match read_message(&mut read_half).await {
                Ok(Some(m)) => {
                    if m.message_type == MsgType::Usr
                        && let Ok(reply) = m.payload.parse::<UsrReply>()
                    {
                        token_tx.send(reply.udp_token).ok();
                    }
                    // other message types
                    if tx.send(NetworkEvent::Message(m)).await.is_err() {
                        return Ok(());
                    }
                }
                Ok(None) => return Ok(()),
                Err(e) => return Err(e),
            }
        }
    });

    let mut udp_token: Option<u64> = None;
    let mut udp_acked = false;
    let mut pos_seq: u32 = 0;
    let mut last_pos_seq: HashMap<u32, u32> = HashMap::new();
    let mut register_timer = interval(REGISTER_RETRY_INTERVAL);
    register_timer.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            cmd = cmd_rx.recv() => match cmd {
                // POS goes over UDP once registration is acked, otherwise over TCP
                Some((MsgType::Pos, p)) if udp_acked => {
                    pos_seq = pos_seq.wrapping_add(1);
                    if let Err(e) = udp.send_pos(pos_seq, p).await {
                        debug!("udp POS send failed: {e}"); // it's ok to drop
                    }
                }
                Some((t, p)) => {
                    let id = stdrandom::random_u32();
                    let bytes = ProtocolMessage::new(t, id, p)?.to_bytes();
                    write_half.write_all(&bytes).await?;
                }
                None => break, // game loop exited
            },

            Some(token) = token_rx.recv() => {
                udp_token = Some(token);
            }

            // retry registration until the server acks it, then stop
            _ = register_timer.tick(), if udp_token.is_some() && !udp_acked => {
                if let Some(token) = udp_token
                    && let Err(e) = udp.register(token).await
                {
                    debug!("udp register failed: {e}");
                }
            }

            udp_msg = udp.recv() => match udp_msg {
                Ok(Some(m)) => match m.message_type {
                    MsgType::Udp => {
                        if !udp_acked {
                            info!("UDP channel established");
                        }
                        udp_acked = true;
                    }
                    MsgType::Pos => {
                        if let Ok(p) = m.payload.parse::<PosPayload>()
                            && is_newer(&mut last_pos_seq, p.drone_id, m.id)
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
                return res?.map_err(Into::into);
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
        Ok(()) => "connection closed".to_string(),
        Err(e) => e.to_string(),
    };

    event_tx.send(NetworkEvent::Disconnected(reason)).await.ok();
}
