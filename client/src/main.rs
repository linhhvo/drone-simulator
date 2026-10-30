use std::{
    error::Error,
    io,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
    time::Duration,
};

use clap::Parser;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    time::timeout,
};
use tokio_rustls::{
    TlsConnector,
    rustls::{
        ClientConfig, RootCertStore,
        crypto::ring,
        pki_types::{CertificateDer, ServerName, pem::PemObject},
    },
};

const DEFAULT_ADDR: &str = "localhost:2000";
const DEFAULT_CERT_PATH: &str = "./cert/local_rootCA.crt";

const HEADER_LENGTH: usize = 12;
const MAX_MSG_LENGTH: usize = 4096;
const VALID_MSG_TYPES: [&str; 5] = ["TST", "USR", "ERR", "MSG", "MET"];

struct ServerMessage {
    id: u32,
    message_type: String,
    payload: String,
}

#[derive(Parser)]
#[command(version)]
struct Args {
    #[arg(value_name = "HOST:PORT", default_value = DEFAULT_ADDR)]
    addr: String,
    #[arg(short, long, value_name = "PATH", default_value = DEFAULT_CERT_PATH)]
    cert: PathBuf,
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

fn build_message(line: &str) -> Result<Vec<u8>, String> {
    let (msg_type, payload) = match line.split_once(char::is_whitespace) {
        Some((t, p)) => (t, p.trim()),
        None => (line, ""),
    };
    let msg_type = msg_type.to_uppercase();

    if !VALID_MSG_TYPES.contains(&msg_type.as_str()) {
        return Err(format!(
            "unknown message type '{msg_type}'. Valid types: {}",
            VALID_MSG_TYPES.join(", ")
        ));
    }

    let length = HEADER_LENGTH + payload.len();
    if length > MAX_MSG_LENGTH {
        return Err(format!(
            "message too long ({length} bytes, max {MAX_MSG_LENGTH})"
        ));
    }

    let id = stdrandom::random_u32();

    let mut message: Vec<u8> = Vec::with_capacity(length);
    message.extend_from_slice(&(length as u32).to_be_bytes());
    message.extend_from_slice(&id.to_be_bytes());
    message.extend_from_slice(msg_type.as_bytes());
    message.push(b' ');
    message.extend_from_slice(payload.as_bytes());
    Ok(message)
}

/// Read one complete frame from the server.
/// Returns `Ok(None)` if the server closed the connection between messages.
async fn read_message<R: AsyncRead + Unpin>(reader: &mut R) -> io::Result<Option<ServerMessage>> {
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

    // Rest of the frame: id (4) + type (4) + payload.
    let mut body = vec![0u8; length - 4];
    reader.read_exact(&mut body).await?;

    let id = u32::from_be_bytes(body[0..4].try_into().unwrap());
    let message_type = String::from_utf8_lossy(&body[4..8]).trim().to_string();
    let payload = String::from_utf8_lossy(&body[8..]).trim().to_string();

    Ok(Some(ServerMessage {
        id,
        message_type,
        payload,
    }))
}

fn log_message(msg: &ServerMessage) {
    match msg.message_type.as_str() {
        "ERR" => eprintln!("[ERR  id={}] {}", msg.id, msg.payload),
        "MSG" => {
            // payload format: <username> <channel> <content>
            let mut parts = msg.payload.splitn(3, ' ');
            let username = parts.next().unwrap_or("?");
            let channel = parts.next().unwrap_or("?");
            let content = parts.next().unwrap_or("");
            println!("({username} - {channel}) {content}");
        }
        "USR" => println!("[USR  id={}] registered as '{}'", msg.id, msg.payload),
        "MET" => println!("[MET  id={}] {}", msg.id, msg.payload),
        "TST" => println!("[TST  id={}] echo: {}", msg.id, msg.payload),
        other => println!("[{other} id={}] {}", msg.id, msg.payload),
    }
}

/// Logs every message from the server until it disconnects (`Ok`) or the connection fails (`Err`).
async fn read_loop<R: AsyncRead + Unpin>(mut reader: R) -> io::Result<()> {
    while let Some(msg) = read_message(&mut reader).await? {
        log_message(&msg);
    }
    Ok(())
}

async fn run(args: Args) -> Result<(), Box<dyn Error>> {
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
    let tls = connector
        .connect(server_name, tcp)
        .await
        .map_err(|e| format!("TLS handshake with {} failed: {e}", args.addr))?;
    println!(
        "Connected to {} over TLS (root CA: {})",
        args.addr,
        args.cert.display()
    );

    let (read_half, mut write_half) = tokio::io::split(tls);
    let mut reader = tokio::spawn(read_loop(read_half));

    println!("Enter protocol messages as: <TYPE> [payload]");
    println!("  TST <text>            echo test");
    println!("  USR <username>        register a username");
    println!("  MSG <channel> <text>  send a chat message (e.g. MSG general hello)");
    println!("  MET                   request server metrics");
    println!("Press Ctrl+C or Ctrl+D to disconnect.\n");

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    let reason = loop {
        tokio::select! {
            line = lines.next_line() => match line {
                Ok(Some(line)) => {
                    let line = line.trim();
                    if line.is_empty() {
                        continue;
                    }
                    match build_message(line) {
                        Ok(bytes) => {
                            if let Err(e) = write_half.write_all(&bytes).await {
                                return Err(format!("Error writing message to server: {e}").into());
                            }
                        }
                        Err(e) => eprintln!("Not sent: {e}"),
                    }
                }
                Ok(None) => break "stdin closed",
                Err(e) => return Err(format!("Failed to read input: {e}").into()),
            },
            res = &mut reader => {
                return match res {
                    Ok(Ok(())) => {
                        println!("Server closed the connection.");
                        Ok(())
                    }
                    Ok(Err(e)) => Err(format!("Connection lost: {e}").into()),
                    Err(e) => Err(format!("Reader task failed: {e}").into()),
                };
            }
            _ = &mut ctrl_c => break "interrupted",
        }
    };

    // User quit: send TLS close_notify and close our write side, then give the
    // server a moment to finish and hang up so any last responses get printed.
    println!("Disconnecting ({reason})...");
    let _ = write_half.shutdown().await;
    if timeout(Duration::from_secs(2), &mut reader).await.is_err() {
        reader.abort();
    }
    Ok(())
}

fn main() -> ExitCode {
    // Exits with usage/help output on invalid arguments, before any runtime is built.
    let args = Args::parse();

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");

    let code = match runtime.block_on(run(args)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    };

    // tokio's stdin is a blocking read that can't be cancelled; don't let
    // runtime shutdown wait for the user to press Enter.
    runtime.shutdown_background();
    code
}
