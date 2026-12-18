use std::{io::IsTerminal, process::ExitCode, time::Duration};

use clap::Parser;
use client::{
    flight,
    network::{Args, run_network},
};
use common::payload::COORD_USERNAME;
use tokio::{sync::mpsc, time::timeout};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

const EVENT_QUEUE_CAPACITY: usize = 64;

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .init();

    let args = Args::parse();
    if args.username.trim() == COORD_USERNAME {
        error!("'{COORD_USERNAME}' is reserved for the coordinator");
        return ExitCode::FAILURE;
    }

    let username = args.username.clone();
    let (commands, cmd_rx) = mpsc::unbounded_channel();
    let (event_tx, events) = mpsc::channel(EVENT_QUEUE_CAPACITY);
    let mut network = tokio::spawn(run_network(args, cmd_rx, event_tx));

    let result = tokio::select! {
        result = flight::run(username, commands, events) => result,
        signal = tokio::signal::ctrl_c() => {
            info!("Disconnecting");
            signal.map_err(|e| e.to_string())
        }
    };

    // Dropping the command sender lets the network task send TLS close_notify.
    if timeout(Duration::from_secs(2), &mut network).await.is_err() {
        warn!("Network shutdown timed out");
        network.abort();
        let _ = network.await;
    }
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(reason) => {
            error!("{reason}");
            ExitCode::FAILURE
        }
    }
}
