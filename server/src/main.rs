use std::{
    collections::HashMap,
    env,
    io::{self, IsTerminal, Result},
    net::SocketAddr,
    sync::{Arc, Mutex, atomic::AtomicU64},
    time::Duration,
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream, tcp::OwnedReadHalf},
    sync::mpsc,
    task,
    time::{Instant, timeout_at},
};

use tracing::{debug, error, info, warn};
use tracing_subscriber::EnvFilter;

use server::protocol::{self, MAX_MSG_LENGTH, ProtocolMessage, build_message, parse_message};
use server::{client::Client, metric::Metric};

struct SharedState {
    counter: AtomicU64,
    clients: Mutex<HashMap<u64, Client>>,
    metrics: Mutex<Metric>,
    available_channels: Mutex<Vec<String>>,
}

#[tokio::main]
async fn main() -> Result<()> {
    // set up tracing for logging
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .init();

    let shared_state = Arc::new(SharedState {
        counter: AtomicU64::new(0),
        clients: Mutex::new(HashMap::new()),
        metrics: Mutex::new(Metric::new()),
        available_channels: Mutex::new(vec!["general".to_string()]),
    });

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

        task::spawn(handle_client(client_id, state, socket, addr));
    }
}

async fn handle_client(
    client_id: u64,
    state: Arc<SharedState>,
    socket: TcpStream,
    address: SocketAddr,
) -> io::Result<()> {
    let (tx, mut rx) = mpsc::channel::<ProtocolMessage>(64);
    let client = Client::new(tx.clone(), address);
    state.clients.lock().unwrap().insert(client_id, client);

    let (mut read_half, mut write_half) = socket.into_split();

    let state_for_writer = Arc::clone(&state);
    // separate task for writing message to client
    task::spawn(async move {
        while let Some(m) = rx.recv().await {
            if let Err(e) = write_half.write_all(&m.to_bytes()).await {
                warn!("failed to send message to client: {:?}", e);
                state_for_writer.metrics.lock().unwrap().add_error_event();
                break;
            }
        }
    });

    let mut msg_buf = vec![0u8; MAX_MSG_LENGTH];

    loop {
        debug!("reading message...");

        // Wait for the first byte of the next message. An idle client is fine: no timeout here.
        if !read_part(
            &mut read_half,
            &mut msg_buf[..1],
            None,
            false,
            &state,
            address,
        )
        .await
        {
            break;
        }

        // Once a message has started, the rest of it must arrive before this deadline.
        // One deadline for the whole message, so a trickle of bytes can't keep resetting it.
        let deadline = Instant::now() + Duration::from_secs(5);
        if !read_part(
            &mut read_half,
            &mut msg_buf[1..4],
            Some(deadline),
            true,
            &state,
            address,
        )
        .await
        {
            break;
        }

        let msg_len = u32::from_be_bytes(msg_buf[..4].try_into().unwrap()) as usize;
        debug!(msg_len);
        // If length is outside of bound [12, protocol::MAX_MSG_LENGTH], write ERR message to client
        if msg_len < 12 || msg_len > MAX_MSG_LENGTH {
            warn!(msg_len, "invalid message length");
            state.metrics.lock().unwrap().add_error_event();

            match protocol::build_message("ERR", None, String::from("invalid message length")) {
                Ok(m) => {
                    if tx.send(m).await.is_err() {
                        warn!("write task for this client ended");
                    }
                }
                Err(e) => {
                    warn!("failed to build message: {:?}", e);
                    state.metrics.lock().unwrap().add_error_event();
                }
            }
            break;
        }

        // Read the rest of the message
        if !read_part(
            &mut read_half,
            &mut msg_buf[4..msg_len],
            Some(deadline),
            true,
            &state,
            address,
        )
        .await
        {
            break;
        }

        let parsed_msg = match parse_message(msg_len, msg_buf[..msg_len].to_vec()) {
            Ok(m) => {
                state.metrics.lock().unwrap().add_message();
                m
            }
            Err(e) => {
                warn!("failed to parse message: {:?}", e.err);
                state.metrics.lock().unwrap().add_error_event();

                match protocol::build_message("ERR", e.request_msg_id, e.err) {
                    Ok(m) => {
                        if tx.send(m).await.is_err() {
                            warn!("write task for this client ended");
                        }
                    }
                    Err(e) => {
                        warn!("failed to build message: {:?}", e);
                        state.metrics.lock().unwrap().add_error_event();
                    }
                }
                break;
            }
        };

        info!(
            client = address.to_string(),
            msg_id = parsed_msg.id,
            msg_length = parsed_msg.length,
            msg_type = parsed_msg.message_type,
            "received message",
        );

        match parsed_msg.message_type.as_str() {
            "TST" => {
                // echo TST message
                if let Err(e) = tx.send(parsed_msg).await {
                    warn!("failed to echo TST message: {:?}", e);
                    break;
                }
            }
            "MET" => {
                let metrics_json = state.metrics.lock().unwrap().to_string().unwrap();
                match protocol::build_message("MET", Some(parsed_msg.id), metrics_json) {
                    Ok(m) => {
                        if let Err(e) = tx.send(m).await {
                            warn!("failed to send MET message: {:?}", e);
                            break;
                        }
                    }
                    Err(e) => {
                        warn!("failed to build MET message: {:?}", e);
                        state.metrics.lock().unwrap().add_error_event();
                        break;
                    }
                };
            } // MET type
            "USR" => {
                if parsed_msg.payload.len() == 0 {
                    state.metrics.lock().unwrap().add_error_event();

                    match build_message(
                        "ERR",
                        Some(parsed_msg.id),
                        String::from("missing username payload"),
                    ) {
                        Ok(m) => {
                            if let Err(e) = tx.send(m).await {
                                warn!("failed to send error message to client: {:?}", e);
                                break;
                            }
                        }
                        Err(e) => {
                            warn!("failed to build error message: {:?}", e);
                            state.metrics.lock().unwrap().add_error_event();
                            break;
                        }
                    }
                    continue;
                }

                let result = check_username(&state, client_id, parsed_msg.payload.clone());

                match result {
                    Ok(()) => {
                        if let Err(e) = tx.send(parsed_msg).await {
                            warn!("failed to echo USR message: {:?}", e);
                            break;
                        }
                    }
                    Err(e) => {
                        state.metrics.lock().unwrap().add_error_event();

                        match build_message("ERR", Some(parsed_msg.id), e) {
                            Ok(m) => {
                                if let Err(e) = tx.send(m).await {
                                    warn!("failed to send error message: {:?}", e);
                                }
                            }
                            Err(e) => {
                                warn!("failed to build error message: {:?}", e);
                                state.metrics.lock().unwrap().add_error_event();
                            }
                        }
                        break;
                    }
                }
            } // USR type
            "MSG" => {
                // extract channel and content from payload
                let parts: Vec<&str> = parsed_msg.payload.splitn(2, ' ').collect();
                // if can't extract both channel and chat content from the payload, send ERR message to client
                if parts.len() < 2 {
                    state.metrics.lock().unwrap().add_error_event();
                    warn!(
                        "missing information in payload -- payload format should be <channel_name> <chat_content>"
                    );
                    match build_message(
                        "ERR",
                        Some(parsed_msg.id),
                        String::from(
                            "missing information in payload -- payload format should be <channel_name> <chat_content>",
                        ),
                    ) {
                        Ok(m) => {
                            if let Err(e) = tx.send(m).await {
                                warn!("failed to send error message: {:?}", e);
                            }
                        }
                        Err(e) => {
                            warn!("failed to build error message: {:?}", e);
                            state.metrics.lock().unwrap().add_error_event();
                        }
                    }
                    break;
                }

                let channel = parts[0];
                let content = parts[1];

                let result = get_broadcast_recipients(&state, client_id, channel);
                if result.is_err() {
                    state.metrics.lock().unwrap().add_error_event();
                    match build_message("ERR", Some(parsed_msg.id), result.unwrap_err().to_string())
                    {
                        Ok(m) => {
                            if let Err(e) = tx.send(m).await {
                                warn!("failed to send error message to client: {:?}", e);
                            }
                        }
                        Err(e) => {
                            state.metrics.lock().unwrap().add_error_event();
                            warn!("failed to build error message: {:?}", e);
                        }
                    }
                    break;
                }

                let (sender, recipients) = result.unwrap();
                let mut disconnect = false;

                // broadcast request chat message to all users in the channel
                for recipient_client in recipients {
                    match build_message(
                        "MSG",
                        Some(recipient_client.2),
                        format!("{} {} {}", sender, channel, content),
                    ) {
                        Ok(m) => match recipient_client.1.try_send(m) {
                            Ok(()) => (),
                            Err(mpsc::error::TrySendError::Full(_)) => {
                                warn!("client's channel is full. dropping message...");
                                state.metrics.lock().unwrap().add_error_event();
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => {
                                warn!("client's channel is closed");
                                // disconnect when the sender's write task is closed but not when a recipient's write task is closed
                                if recipient_client.0 == client_id {
                                    disconnect = true;
                                }
                            }
                        },
                        Err(e) => {
                            warn!("cannot build MSG message: {}", e);
                            state.metrics.lock().unwrap().add_error_event();
                        }
                    };
                }

                if disconnect {
                    break;
                }
            } // MSG type
            _ => {
                warn!("invalid message type");
                match protocol::build_message(
                    "ERR",
                    Some(parsed_msg.id),
                    String::from("invalid message type"),
                ) {
                    Ok(m) => {
                        if tx.send(m).await.is_err() {
                            warn!("write task for this client ended");
                        }
                    }
                    Err(e) => {
                        warn!("failed to build message: {}", e);
                    }
                }
                state.metrics.lock().unwrap().add_error_event();
                break;
            }
        }
    } // end of read loop

    // Drop client connection
    state.clients.lock().unwrap().remove(&client_id);
    info!("Removed client {} from state", address);
    Ok(())
}

/// Reads exactly `buf.len()` bytes, giving up at `deadline` if one is given.
/// Returns false when the connection should be dropped, after logging and counting why.
/// `mid_frame` says whether part of a message has already arrived.
async fn read_part(
    read_half: &mut OwnedReadHalf,
    buf: &mut [u8],
    deadline: Option<Instant>,
    mid_frame: bool,
    state: &SharedState,
    address: SocketAddr,
) -> bool {
    let result = match deadline {
        Some(d) => match timeout_at(d, read_half.read_exact(buf)).await {
            Ok(r) => r,
            Err(_) => {
                warn!("timed out waiting for the rest of a message from {address}");
                state.metrics.lock().unwrap().add_error_event();
                return false;
            }
        },
        None => read_half.read_exact(buf).await,
    };

    match result {
        Ok(_) => true,
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof && !mid_frame => {
            info!("Client {address} disconnected");
            false
        }
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
            warn!("Client {address} disconnected in the middle of a message");
            state.metrics.lock().unwrap().add_error_event();
            false
        }
        Err(e) => {
            warn!("Error reading from client {address}: {e:?}");
            state.metrics.lock().unwrap().add_error_event();
            false
        }
    }
}

/// Check if username in request USR message is available and register if username is available
fn check_username(
    state: &SharedState,
    client_id: u64,
    payload: String,
) -> core::result::Result<(), String> {
    let mut clients = state.clients.lock().unwrap();
    let username_taken = clients
        .values()
        .any(|c| c.username().as_deref() == Some(payload.as_str()));
    if username_taken {
        return Err(String::from("username already taken"));
    }

    clients
        .get_mut(&client_id)
        .ok_or("client not found")?
        .register_user(payload.clone(), String::from("general"))
        .map_err(|e| format!("failed to register user: {:?}", e))
}

/// Gets all clients that are in the channel to broadcast message.
/// Returns the sender client's username and a vector of recipient's client ID, channel senders and message ID
fn get_broadcast_recipients(
    state: &SharedState,
    client_id: u64,
    channel: &str,
) -> core::result::Result<(String, Vec<(u64, mpsc::Sender<ProtocolMessage>, u32)>), String> {
    if !state
        .available_channels
        .lock()
        .unwrap()
        .contains(&channel.to_string())
    {
        return Err(String::from("invalid channel"));
    }

    let mut clients = state.clients.lock().unwrap();

    let sender = clients
        .get(&client_id)
        .ok_or("client not found")?
        .username()
        .ok_or("user is not registered for this client")?;

    let recipients = clients
        .iter_mut()
        .filter(|(_, c)| c.is_registered() && c.in_channel(channel))
        .map(|(id, c)| (*id, c.tx(), c.next_msg_id()))
        .collect();

    Ok((sender, recipients))
}
