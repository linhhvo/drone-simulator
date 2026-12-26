use std::{
    error::Error,
    io::{self, IsTerminal},
    process::ExitCode,
};

use clap::Parser;
use client::{
    connection::{heartbeat_timer, read_session_message, send_command, write_message},
    network::{Args, ConnectionArgs, SessionError, connect_tls, register},
    username_width,
};
use common::{
    COORD_USERNAME,
    message::{HEARTBEAT, MsgType, SHUTDOWN_TIMEOUT},
    payload::{LstPayload, SttPayload},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWriteExt, BufReader},
    time::timeout,
};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

enum Command<'a> {
    Tsk(u32),
    Lst,
    Tst(&'a str),
}

fn parse_command(line: &str) -> Result<Command<'_>, String> {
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
        "tst" => Command::Tst(rest),
        other => return Err(format!("command {other} is not supported for this client")),
    };
    Ok(command)
}

async fn read_loop<R: AsyncRead + Unpin>(mut reader: R) -> io::Result<()> {
    while let Some(msg) = read_session_message(&mut reader).await? {
        match msg.message_type {
            MsgType::Stt => match msg.payload.parse::<SttPayload>() {
                Ok(p) => info!("[STT] drone #{} is now {}", p.drone_id, p.status),
                Err(e) => warn!("invalid STT payload '{}': {e}", msg.payload),
            },
            MsgType::Tsk => info!("[TSK] task assigned to drone #{}", msg.payload.trim()),
            MsgType::Lst => match serde_json::from_str::<LstPayload>(&msg.payload) {
                Ok(drones) if drones.is_empty() => println!("No drones connected"),
                Ok(drones) => {
                    let width = username_width(drones.values().map(|(name, _)| name.as_str()));
                    println!("{:<10}  {:<width$}  STATUS", "ID", "USERNAME");
                    for (id, (name, status)) in drones {
                        println!("{id:<10}  {name:<width$}  {status}");
                    }
                }
                Err(e) => warn!("invalid LST payload '{}': {e}", msg.payload),
            },
            MsgType::Tst => info!("[TST] echo: {}", msg.payload),
            MsgType::Err => warn!("[ERR] {}", msg.payload),
            _ => {}
        }
    }
    Ok(())
}

async fn run(args: Args) -> Result<(), Box<dyn Error>> {
    let mut tls = connect_tls(&args)
        .await
        .map_err(|e| format!("Connection failed: {e:?}"))?;
    register(&mut tls, &args.username)
        .await
        .map_err(|e| format!("{e:?}"))?;

    let (read_half, mut write_half) = tokio::io::split(tls);
    let mut reader = tokio::spawn(read_loop(read_half));

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);
    let mut heartbeat = heartbeat_timer();

    let reason = loop {
        tokio::select! {
            _ = heartbeat.tick() => write_message(&mut write_half, &HEARTBEAT).await?,
            line = lines.next_line() => match line {
                Ok(Some(line)) => {
                    let line = line.trim();
                    if line.is_empty() {
                        continue;
                    }

                    match parse_command(line) {
                        Ok(Command::Tsk(drone_id)) => {
                            send_command(&mut write_half, MsgType::Tsk, drone_id.to_string()).await?;
                        }
                        Ok(Command::Lst) => send_command(&mut write_half, MsgType::Lst, "").await?,
                        Ok(Command::Tst(text)) => send_command(&mut write_half, MsgType::Tst, text).await?,
                        Err(e) => eprintln!("{e}"),
                    }
                },
                Ok(None) => break "stdin closed",
                Err(e) => return Err(format!("Failed to read input: {e}").into()),
            },
            res = &mut reader => {
                return match res {
                    Ok(Ok(())) => {
                        println!("{}", SessionError::Closed);
                        Ok(())
                    }
                    Ok(Err(e)) => Err(format!("Connection lost: {e}").into()),
                    Err(e) => Err(format!("Reader task failed: {e}").into()),
                };
            }
            _ = &mut ctrl_c => break "interrupted",
        }
    };

    info!("Disconnecting ({reason})...");
    let shutdown = async {
        let _ = write_half.shutdown().await;
        let _ = (&mut reader).await;
    };
    if timeout(SHUTDOWN_TIMEOUT, shutdown).await.is_err() {
        reader.abort();
    }
    Ok(())
}

fn main() -> ExitCode {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .init();

    let args = ConnectionArgs::parse().with_username(COORD_USERNAME);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");

    let code = match runtime.block_on(run(args)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            error!("{e}");
            ExitCode::FAILURE
        }
    };

    runtime.shutdown_background();
    code
}
