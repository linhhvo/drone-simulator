use std::{io::IsTerminal, num::NonZeroU16, process::ExitCode, time::Duration};

use clap::Parser;
use client::{
    flight,
    network::{Args, ConnectionArgs, NetworkEvent, SessionError, run_network},
};
use common::{COORD_USERNAME, MAX_USERNAME_LENGTH, SUPERVISOR_USERNAME, message::SHUTDOWN_TIMEOUT};
use tokio::{
    sync::{mpsc, watch},
    task::JoinSet,
    time::{sleep, timeout},
};
use tracing::{Instrument, error, info, warn};
use tracing_subscriber::EnvFilter;

const EVENT_QUEUE_CAPACITY: usize = 64;
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

#[derive(Parser)]
#[command(version)]
struct Cli {
    #[arg(short, long)]
    username: String,
    #[command(flatten)]
    connection: ConnectionArgs,
    /// Run multiple drones as <username>-1, <username>-2, and so on.
    #[arg(long, default_value = "1")]
    count: NonZeroU16,
    /// Retry temporary connection failures and register each time as an idle drone.
    #[arg(long)]
    reconnect: bool,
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

    let Cli {
        username,
        connection,
        count,
        reconnect,
    } = Cli::parse();
    let username = username.trim();
    if username.is_empty() || username.contains(char::is_whitespace) {
        error!("A username must be a single nonempty word");
        return ExitCode::FAILURE;
    }
    if matches!(username, COORD_USERNAME | SUPERVISOR_USERNAME) {
        error!("'{username}' is a reserved username");
        return ExitCode::FAILURE;
    }

    let drone_name = |index: u16| {
        if count.get() > 1 {
            format!("{username}-{index}")
        } else {
            username.to_owned()
        }
    };
    if drone_name(count.get()).len() > MAX_USERNAME_LENGTH {
        error!("Username including any suffix must be at most {MAX_USERNAME_LENGTH} bytes");
        return ExitCode::FAILURE;
    }

    let (shutdown, _) = watch::channel(());
    let mut drones = JoinSet::new();
    for index in 1..=count.get() {
        let args = connection.clone().with_username(drone_name(index));
        let stop = shutdown.subscribe();
        drones.spawn(async move {
            run_drone(&args, reconnect, stop)
                .await
                .map_err(|e| (args.username, e))
        });
    }

    let mut status = ExitCode::SUCCESS;
    let mut stopping = false;
    let mut reported_close = false;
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
                Ok(Ok(())) => {}
                Ok(Err((_, SessionError::Closed))) => {
                    if !reported_close {
                        println!("{}", SessionError::Closed);
                        reported_close = true;
                    }
                }
                Ok(Err((username, reason))) => {
                    error!("{username}: {reason}");
                    status = ExitCode::FAILURE;
                }
                Err(e) => {
                    error!("Drone task failed: {e}");
                    status = ExitCode::FAILURE;
                }
            }
        }
    }
    status
}

fn retry_delay(previous_retries: u32, jitter: f64) -> Duration {
    let base = INITIAL_BACKOFF
        .saturating_mul(2u32.saturating_pow(previous_retries))
        .min(MAX_BACKOFF);
    base.mul_f64(0.75 + 0.25 * jitter)
}

#[tracing::instrument(name = "drone", skip_all, fields(username = %args.username))]
async fn run_drone(
    args: &Args,
    reconnect: bool,
    mut shutdown: watch::Receiver<()>,
) -> Result<(), SessionError> {
    let mut retries = 0;
    loop {
        let reason = match run_session(args, &mut shutdown, &mut retries).await {
            Err(e @ (SessionError::Closed | SessionError::Retryable(_))) if reconnect => e,
            result => return result,
        };
        let delay = retry_delay(retries, stdrandom::fast_f64());
        retries = retries.saturating_add(1);
        warn!(username = %args.username, attempt = retries, ?delay, %reason, "Retrying connection");
        tokio::select! {
            biased;
            _ = shutdown.changed() => return Ok(()),
            _ = sleep(delay) => {}
        }
    }
}

async fn run_session(
    args: &Args,
    shutdown: &mut watch::Receiver<()>,
    retries: &mut u32,
) -> Result<(), SessionError> {
    let (commands, cmd_rx) = mpsc::unbounded_channel();
    let (event_tx, mut events) = mpsc::channel(EVENT_QUEUE_CAPACITY);
    let mut network = tokio::spawn(run_network(args.clone(), cmd_rx, event_tx).in_current_span());

    let result = tokio::select! {
        biased;
        _ = shutdown.changed() => Ok(()),
        result = async move {
            let id = match events.recv().await {
                Some(NetworkEvent::Registered(id)) => id,
                Some(NetworkEvent::Disconnected(reason)) => return Err(reason),
                Some(NetworkEvent::Message(_)) => return Err(SessionError::Fatal("Message before registration".into())),
                None => return Err(SessionError::Fatal("Network task stopped".into())),
            };
            *retries = 0;
            flight::run(id, commands, events).await
        } => result,
    };

    match timeout(SHUTDOWN_TIMEOUT, &mut network).await {
        Ok(joined) => joined.map_err(|e| SessionError::Fatal(e.to_string()))?,
        Err(_) => {
            warn!("Network shutdown timed out");
            network.abort();
            let _ = network.await;
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_delay_caps_before_applying_jitter() {
        for (retry, seconds) in [
            (0, 1),
            (1, 2),
            (2, 4),
            (3, 8),
            (4, 16),
            (5, 30),
            (6, 30),
            (u32::MAX, 30),
        ] {
            let base = Duration::from_secs(seconds);
            assert_eq!(retry_delay(retry, 0.0), base * 3 / 4);
            assert_eq!(retry_delay(retry, 0.5), base * 7 / 8);
            assert_eq!(retry_delay(retry, 1.0), base);
        }
    }
}
