use std::{
    io::{self, IsTerminal, Result},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use clap::Parser;
use server::{
    client_task::client_task,
    shared_state::{LockExt, SharedState},
    validators::map_size_in_range,
};
use tokio::{
    net::{TcpListener, UdpSocket},
    task,
    time::timeout,
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        ServerConfig,
        crypto::ring,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    },
};

use tracing::{debug, error, info, warn};
use tracing_subscriber::EnvFilter;

const DEFAULT_CERT_PATH: &str = "./cert/server.crt";
const DEFAULT_KEY_PATH: &str = "./cert/server.key";
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

const MAP_HEIGHT: &str = "100";
const MAP_WIDTH: &str = "100";

#[derive(Parser)]
#[command(version)]
struct Args {
    #[arg(value_name = "PORT")]
    port: u16,
    #[arg(long, value_name = "PATH", default_value = DEFAULT_CERT_PATH)]
    cert: PathBuf,
    #[arg(long, value_name = "PATH", default_value = DEFAULT_KEY_PATH)]
    key: PathBuf,
    #[arg(long, default_value= MAP_HEIGHT, value_parser=map_size_in_range)]
    map_height: f32,
    #[arg(long, default_value=MAP_WIDTH, value_parser=map_size_in_range)]
    map_width: f32,
}

/// Load the PEM certificate chain and private key and build a TLS acceptor from them.
fn build_tls_acceptor(cert_path: &Path, key_path: &Path) -> Result<TlsAcceptor> {
    let invalid = |msg: String| io::Error::new(io::ErrorKind::InvalidData, msg);

    let certs = CertificateDer::pem_file_iter(cert_path)
        .map_err(|e| {
            invalid(format!(
                "cannot read certificate file {}: {e}",
                cert_path.display()
            ))
        })?
        .collect::<core::result::Result<Vec<_>, _>>()
        .map_err(|e| invalid(format!("invalid PEM in {}: {e}", cert_path.display())))?;
    if certs.is_empty() {
        return Err(invalid(format!(
            "no certificates found in {}",
            cert_path.display()
        )));
    }

    // Accepts PKCS#8, PKCS#1 (RSA) and SEC1 (EC) PEM private keys.
    let key = PrivateKeyDer::from_pem_file(key_path).map_err(|e| {
        invalid(format!(
            "cannot read private key file {}: {e}",
            key_path.display()
        ))
    })?;

    let config = ServerConfig::builder_with_provider(Arc::new(ring::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| invalid(format!("TLS setup failed: {e}")))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| invalid(format!("certificate/key rejected (do they match?): {e}")))?;

    Ok(TlsAcceptor::from(Arc::new(config)))
}

#[tokio::main]
async fn main() -> Result<()> {
    // Exits with usage/help output on invalid arguments.
    let args = Args::parse();

    // set up tracing for logging
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .init();

    let shared_state = Arc::new(SharedState::new(args.map_height, args.map_width));

    debug!("server starting...");

    let address = SocketAddr::from(([0, 0, 0, 0], args.port));

    let acceptor = match build_tls_acceptor(&args.cert, &args.key) {
        Ok(a) => {
            info!(
                "loaded TLS certificate {} and key {}",
                args.cert.display(),
                args.key.display()
            );
            a
        }
        Err(e) => {
            error!("failed to set up TLS: {e}");
            info!("shutting down...");
            shared_state.metrics.lock_or_recover().add_error_event();
            return Err(e);
        }
    };

    let server = match TcpListener::bind(address).await {
        Ok(s) => s,
        Err(e) => {
            error!("failed to bind to address {address}");
            info!("shutting down...");
            shared_state.metrics.lock_or_recover().add_error_event();
            return Err(e);
        }
    };

    let udp = Arc::new(UdpSocket::bind(address).await?);
    let _ = shared_state.udp_socket.set(Arc::clone(&udp));
    task::spawn(server::udp::udp_task(udp, Arc::clone(&shared_state)));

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
                shared_state.metrics.lock_or_recover().add_error_event();
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };

        let state = Arc::clone(&shared_state);
        let acceptor = acceptor.clone();

        task::spawn(async move {
            // The handshake runs in the client's own task, with a deadline, so a slow or
            // stalled client can't hold up the accept loop.
            let tls_stream = match timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(socket)).await {
                Ok(Ok(s)) => s,
                Ok(Err(e)) => {
                    warn!("TLS handshake with {addr} failed: {e}");
                    state.metrics.lock_or_recover().add_error_event();
                    return;
                }
                Err(_) => {
                    warn!("TLS handshake with {addr} timed out");
                    state.metrics.lock_or_recover().add_error_event();
                    return;
                }
            };

            let client_id = state
                .next_client_id
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            state.metrics.lock_or_recover().add_connection();

            if let Err(e) = client_task(client_id, state, tls_stream, addr).await {
                warn!("client task for {addr} ended with error: {e:?}");
            }
        });
    }
}
