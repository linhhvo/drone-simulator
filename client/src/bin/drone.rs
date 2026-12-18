use std::{io::IsTerminal, num::NonZeroU16, process::ExitCode, time::Duration};

use clap::Parser;
use client::{
    flight,
    network::{Args, run_network},
};
use common::payload::COORD_USERNAME;
use tokio::{
    sync::{mpsc, watch},
    task::JoinSet,
    time::timeout,
};
use tracing::{Instrument, error, info, warn};
use tracing_subscriber::EnvFilter;

const EVENT_QUEUE_CAPACITY: usize = 64;

#[derive(Parser)]
#[command(version)]
struct Cli {
    #[command(flatten)]
    drone: Args,
    /// Run multiple drones as <username>-1, <username>-2, and so on.
    #[arg(long, default_value = "1")]
    count: NonZeroU16,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .init();

    let Cli { drone, count } = Cli::parse();
    let username = drone.username.trim();
    if username.is_empty() || username.contains(char::is_whitespace) {
        error!("A username must be a single nonempty word");
        return ExitCode::FAILURE;
    }
    if username == COORD_USERNAME {
        error!("'{COORD_USERNAME}' is reserved for the coordinator");
        return ExitCode::FAILURE;
    }

    let (shutdown, _) = watch::channel(());
    let mut drones = JoinSet::new();
    for index in 1..=count.get() {
        let mut args = drone.clone();
        if count.get() > 1 {
            args.username = format!("{username}-{index}");
        }
        let stop = shutdown.subscribe();
        drones.spawn(async move {
            let name = args.username.clone();
            run_drone(args, stop)
                .await
                .map_err(|e| format!("{name}: {e}"))
        });
    }

    let mut status = ExitCode::SUCCESS;
    let mut stopping = false;
    let interrupt = tokio::signal::ctrl_c();
    tokio::pin!(interrupt);
    while !drones.is_empty() {
        tokio::select! {
            signal = &mut interrupt, if !stopping => {
                if let Err(e) = signal {
                    error!("Failed to listen for Ctrl-C: {e}");
                    status = ExitCode::FAILURE;
                }
                info!("Disconnecting all drones");
                stopping = true;
                shutdown.send_replace(());
            }
            Some(result) = drones.join_next() => match result {
                Ok(Ok(())) => {} //task finished normally and run_drone() returned successfully
                //Tokio successfully executed the task but run_drone() returned an error
                Ok(Err(reason)) => {
                    error!("{reason}");
                    status = ExitCode::FAILURE;
                }
                //The Tokio task itself failed to complete normally
                Err(e) => {
                    error!("Drone task failed: {e}");
                    status = ExitCode::FAILURE;
                }
            }
        }
    }
    status
}

#[tracing::instrument(name = "drone", skip_all, fields(username = %args.username))]
async fn run_drone(args: Args, mut shutdown: watch::Receiver<()>) -> Result<(), String> {
    let username = args.username.clone();
    let (commands, cmd_rx) = mpsc::unbounded_channel();
    let (event_tx, events) = mpsc::channel(EVENT_QUEUE_CAPACITY);
    let mut network = tokio::spawn(run_network(args, cmd_rx, event_tx).in_current_span());

    let result = tokio::select! {
        result = flight::run(username, commands, events) => result,
        _ = shutdown.changed() => Ok(()),
    };

    // Dropping the command sender lets the network task send TLS close_notify.
    match timeout(Duration::from_secs(2), &mut network).await {
        Ok(joined) => joined.map_err(|e| e.to_string())?,
        Err(_) => {
            warn!("Network shutdown timed out");
            network.abort();
            let _ = network.await;
        }
    }
    result
}
