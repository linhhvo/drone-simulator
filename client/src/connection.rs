use std::{io, path::Path, time::Duration};

use common::message::{
    HEADER_LENGTH, HEARTBEAT, HEARTBEAT_INTERVAL, LIVENESS_TIMEOUT, MAX_MSG_LENGTH, MsgType,
    ProtocolMessage, parse_message,
};
use rustls::{
    RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    time::{Instant, Interval, MissedTickBehavior, interval_at, timeout},
};

pub const DEFAULT_ADDR: &str = "localhost:2000";
pub const DEFAULT_CERT_PATH: &str = "./cert/local_rootCA.crt";

pub fn heartbeat_timer() -> Interval {
    let mut timer = interval_at(Instant::now() + HEARTBEAT_INTERVAL, HEARTBEAT_INTERVAL);
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    timer
}

pub async fn send_command<W: AsyncWrite + Unpin>(
    writer: &mut W,
    kind: MsgType,
    payload: impl Into<String>,
) -> io::Result<()> {
    // Reserve ID zero for automatic echoes, including when a user types an empty tst.
    let id = stdrandom::random_u32().max(1);
    let msg = ProtocolMessage::new(kind, id, payload)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    write_message(writer, &msg).await
}

pub async fn write_message<W: AsyncWrite + Unpin>(
    writer: &mut W,
    msg: &ProtocolMessage,
) -> io::Result<()> {
    timeout(Duration::from_secs(5), writer.write_all(&msg.to_bytes()))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "TCP write timed out"))?
}

/// Heartbeat echoes refresh the deadline without reaching application code.
pub async fn read_session_message<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> io::Result<Option<ProtocolMessage>> {
    loop {
        let frame = timeout(LIVENESS_TIMEOUT, read_message(reader))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "server liveness timeout"))??;
        if frame.as_ref() != Some(&HEARTBEAT) {
            return Ok(frame);
        }
    }
}

/// Load the PEM root CA certificate(s) at `path` into a trust store.
pub fn load_root_store(path: &Path) -> Result<RootCertStore, String> {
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
pub fn host_of(addr: &str) -> Result<&str, String> {
    let (host, _port) = addr
        .rsplit_once(':')
        .ok_or_else(|| format!("invalid address '{addr}', expected <host>:<port>"))?;
    Ok(host.trim_start_matches('[').trim_end_matches(']'))
}

/// Read one complete frame from the server.
/// Returns `Ok(None)` if the server closed the connection between messages.
pub async fn read_message<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> io::Result<Option<ProtocolMessage>> {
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

    parse_message(&buf)
        .map(Some)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.err))
}
