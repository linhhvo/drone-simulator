use std::{
    error::Error,
    io::{self, IsTerminal},
    path::PathBuf,
    process::ExitCode,
    sync::Arc,
    time::Duration,
};

use clap::Parser;
use client::connection::{DEFAULT_ADDR, DEFAULT_CERT_PATH, host_of, load_root_store, read_message};
use common::{
    COORD_USERNAME,
    message::{
        MsgType::{self},
        ProtocolMessage,
    },
    payload::SttPayload,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    net::TcpStream,
    time::timeout,
};
use tokio_rustls::{
    TlsConnector,
    rustls::{ClientConfig, crypto::ring, pki_types::ServerName},
};
use tracing::{debug, info, warn};
use tracing_subscriber::EnvFilter;

enum Command<'a> {
    Tsk(u32),
    Lst,
    Tst(Option<&'a str>),
}

#[derive(Parser)]
#[command(version)]
struct Args {
    #[arg(value_name = "HOST:PORT", default_value = DEFAULT_ADDR)]
    addr: String,
    #[arg(short, long, value_name = "PATH", default_value = DEFAULT_CERT_PATH)]
    cert: PathBuf,
}

/// Parse one line of operator input.
fn parse_command(line: &str) -> Result<Command<'_>, String> {
    let line = line.trim();
    if line.is_empty() {
        return Err("empty command".to_string());
    }
    let (name, rest) = line
        .split_once(char::is_whitespace)
        .map_or((line, ""), |(n, r)| (n, r.trim()));

    let command = match name.to_ascii_lowercase().as_str() {
        "tsk" => {
            let mut args = rest.split_whitespace();
            let raw = args.next().ok_or("usage: tsk <drone_id>")?;
            let id = raw
                .parse::<u32>()
                .map_err(|_| format!("invalid drone id '{raw}'"))?;
            if args.next().is_some() {
                return Err(format!("too many arguments for '{name}'"));
            }
            Command::Tsk(id)
        }
        "lst" => {
            if !rest.is_empty() {
                return Err(format!("too many arguments for '{name}'"));
            }
            Command::Lst
        }
        // Everything after the command name is the echo text, spaces included.
        "tst" => Command::Tst((!rest.is_empty()).then_some(rest)),
        other => return Err(format!("command {other} is not supported for this client")),
    };
    Ok(command)
}

async fn read_loop<R: AsyncRead + Unpin>(mut reader: R) -> io::Result<()> {
    while let Some(msg) = read_message(&mut reader).await? {
        match msg.message_type {
            MsgType::Usr => info!("[USR  id={}] registered as '{COORD_USERNAME}'", msg.id),
            MsgType::Stt => match msg.payload.parse::<SttPayload>() {
                Ok(p) => info!("[STT] drone #{} is now {}", p.drone_id, p.status),
                Err(e) => warn!("invalid STT payload '{}': {e}", msg.payload),
            },
            MsgType::Tsk => info!("[TSK] task assigned to drone #{}", msg.payload.trim()),
            MsgType::Lst => println!("{}", msg.payload),
            MsgType::Tst => info!("[TST] echo: {}", msg.payload),
            MsgType::Err => warn!("[ERR] {}", msg.payload),
            _ => {}
        }
    }
    Ok(())
}

async fn send_msg<W: AsyncWrite + Unpin>(
    writer: &mut W,
    msg_type: MsgType,
    payload: &str,
) -> Result<(), String> {
    let id = stdrandom::random_u32();
    let bytes = ProtocolMessage::new(msg_type, id, payload)?.to_bytes();
    writer
        .write_all(&bytes)
        .await
        .map_err(|e| format!("Error writing message to server: {e}"))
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
    info!(
        "Connected to {} over TLS (root CA: {})",
        args.addr,
        args.cert.display()
    );

    let (read_half, mut write_half) = tokio::io::split(tls);
    let mut reader = tokio::spawn(read_loop(read_half));

    // Register as the coordinator
    send_msg(&mut write_half, MsgType::Usr, COORD_USERNAME).await?;

    // take message from user input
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

                    match parse_command(line) {
                        Ok(Command::Tsk(drone_id)) => {
                            send_msg(&mut write_half, MsgType::Tsk, &drone_id.to_string()).await?;
                        }
                        Ok(Command::Lst) => send_msg(&mut write_half, MsgType::Lst, "").await?,
                        Ok(Command::Tst(p)) => send_msg(&mut write_half, MsgType::Tst, p.unwrap_or("")).await?,
                        Err(e) => eprintln!("{e}"),
                    }
                },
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
    info!("Disconnecting ({reason})...");
    let _ = write_half.shutdown().await;
    if timeout(Duration::from_secs(2), &mut reader).await.is_err() {
        reader.abort();
    }
    Ok(())
}

fn main() -> ExitCode {
    // set up tracing for logging
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .init();

    let args = Args::parse();

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");

    let code = match runtime.block_on(run(args)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            debug!("{e}");
            ExitCode::FAILURE
        }
    };

    runtime.shutdown_background();
    code
}
