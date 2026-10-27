use std::{
    env,
    io::{self, IsTerminal, Result},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

use server::{client_task::client_task, shared_state::SharedState};
use tokio::{net::TcpListener, task};

use tracing::{debug, error, info, warn};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    // set up tracing for logging
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .init();

    let shared_state = Arc::new(SharedState::new());

    let args: Vec<String> = env::args().collect();
    if args.len() != 2 {
        error!("Invalid command arguments. Requires argument: <port>");
        info!("shutting down...");
        shared_state.metrics.lock().unwrap().add_error_event();
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid command",
        ));
    }

    debug!("server starting...");

    let address: SocketAddr = match format!("0.0.0.0:{}", &args[1]).parse() {
        Ok(a) => a,
        Err(e) => {
            error!("failed to parse socket address");
            info!("shutting down...");
            shared_state.metrics.lock().unwrap().add_error_event();
            return Err(io::Error::new(io::ErrorKind::InvalidInput, e));
        }
    };

    let server = match TcpListener::bind(address).await {
        Ok(s) => s,
        Err(e) => {
            error!("failed to bind to address {address}");
            info!("shutting down...");
            shared_state.metrics.lock().unwrap().add_error_event();
            return Err(e);
        }
    };

    loop {
        debug!("waiting for connection...");
        let (socket, addr) = match server.accept().await {
            Ok((s, a)) => {
                info!("Accepting connection from {}", a.to_string());
                (s, a)
            }
            Err(e) if e.kind() == io::ErrorKind::ConnectionAborted => {
                warn!("client aborted connection: {:?}", e);
                continue;
            }
            Err(e) => {
                error!("failed to accept connection from client: {:?}", e);
                shared_state.metrics.lock().unwrap().add_error_event();
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };

        let client_id = shared_state
            .counter
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        shared_state.metrics.lock().unwrap().add_connection();

        let state = Arc::clone(&shared_state);

        task::spawn(client_task(client_id, state, socket, addr));
    }
}
