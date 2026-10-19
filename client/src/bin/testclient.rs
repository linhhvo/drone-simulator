use clap::Parser;
use tracing::{debug, info};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::MakeWriter;

use std::any::Any;
use std::cell::RefCell;
use std::io::{self, Error, Read, Write};
use std::net::TcpStream;
use std::panic::{self, AssertUnwindSafe};
use std::str::from_utf8;
use std::sync::mpsc;
use std::thread::{self, sleep};
use std::time::{Duration, Instant};

#[derive(Parser, Debug)]
#[command(version, about, long_about=None)]
struct Args {
    #[arg(short, long, default_value = "0.0.0.0")]
    address: String,

    #[arg(short, long, default_value_t = 2000)]
    port: u16,

    /// Base username. Each thread derives its own from this (e.g. "<base>-valid"),
    /// because the server rejects duplicate usernames.
    #[arg(short, long)]
    username: String,
}

#[derive(Debug, PartialEq, Clone)]
pub struct ProtocolMessage {
    pub length: usize,
    pub id: u32,
    pub message_type: String,
    pub payload: String,
}

pub const MAX_MSG_LENGTH: usize = 160;
const READ_TIMEOUT: Duration = Duration::from_secs(5);
const CHAT_CONTENT: &str = "hello chat";

/// Tracing target for thread spawn/start/finish events. These are printed immediately,
/// in real time order, instead of being buffered into the job's log block.
const LIFECYCLE: &str = "lifecycle";

impl ProtocolMessage {
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut msg_bytes: Vec<u8> = Vec::new();
        msg_bytes.extend(&(self.length as u32).to_be_bytes());
        msg_bytes.extend(self.id.to_be_bytes());
        msg_bytes.extend(format!("{} ", self.message_type).as_bytes());
        msg_bytes.extend(self.payload.as_bytes());
        return msg_bytes;
    }
}

/// Build a well-formed message; the length field is computed from the payload.
fn msg(id: u32, message_type: &str, payload: &str) -> ProtocolMessage {
    ProtocolMessage {
        length: 12 + payload.len(),
        id,
        message_type: message_type.to_string(),
        payload: payload.to_string(),
    }
}

fn parse_message(socket: &mut TcpStream) -> io::Result<ProtocolMessage> {
    let mut len_buf = [0u8; 4];
    socket.read_exact(&mut len_buf).map_err(|e| {
        if matches!(
            e.kind(),
            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
        ) {
            Error::new(
                io::ErrorKind::TimedOut,
                "timed out waiting for the server's reply",
            )
        } else {
            e
        }
    })?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if !(12..=MAX_MSG_LENGTH).contains(&len) {
        return Err(Error::new(
            io::ErrorKind::InvalidData,
            "invalid frame length",
        ));
    }

    let mut rest = vec![0u8; len - 4];
    socket.read_exact(&mut rest)?;

    let id = u32::from_be_bytes(rest[0..4].try_into().unwrap());
    let msg_type = from_utf8(&rest[4..8]).map_err(|e| Error::new(io::ErrorKind::InvalidData, e))?;
    let payload = from_utf8(&rest[8..]).map_err(|e| Error::new(io::ErrorKind::InvalidData, e))?;

    Ok(ProtocolMessage {
        length: len,
        id,
        message_type: msg_type.trim().to_string(),
        payload: payload.to_string(),
    })
}

/// Read the next reply, skipping chat broadcasts that were sent by someone else.
///
/// Every registered client is in "general", so with several clients running at once
/// a MSG from another thread can arrive at any time. `from` is the username whose
/// MSG we do want (our own copy, or the one we are waiting for).
fn read_reply(socket: &mut TcpStream, from: &str) -> io::Result<ProtocolMessage> {
    let prefix = format!("{from} ");
    loop {
        let m = parse_message(socket)?;
        if m.message_type == "MSG" && !m.payload.starts_with(&prefix) {
            info!("skipping broadcast from another client: {:?}", m.payload);
            continue;
        }
        return Ok(m);
    }
}

fn connect(address: &str) -> io::Result<TcpStream> {
    let socket = TcpStream::connect(address)?;
    socket.set_read_timeout(Some(READ_TIMEOUT))?; // a stuck server fails the test instead of hanging it
    socket.set_nodelay(true)?; // don't let Nagle merge the pieces of a split message
    Ok(socket)
}

fn send(socket: &mut TcpStream, m: &ProtocolMessage) -> io::Result<()> {
    socket.write_all(&m.to_bytes())?;
    info!("write message {:?}", m);
    Ok(())
}

/// Write `bytes` in pieces, cutting at the given offsets, pausing between pieces
/// so the server sees them as separate reads.
fn send_in_pieces(socket: &mut TcpStream, bytes: &[u8], cuts: &[usize]) -> io::Result<()> {
    let mut start = 0;
    for &end in cuts.iter().chain(std::iter::once(&bytes.len())) {
        socket.write_all(&bytes[start..end])?;
        sleep(Duration::from_millis(30));
        start = end;
    }
    Ok(())
}

/// Assert that no reply is waiting, without consuming any bytes.
fn assert_no_reply(socket: &mut TcpStream) -> io::Result<()> {
    let old = socket.read_timeout()?;
    socket.set_read_timeout(Some(Duration::from_millis(200)))?;
    let mut b = [0u8; 1];
    let result = socket.peek(&mut b);
    socket.set_read_timeout(old)?;
    match result {
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
            ) =>
        {
            info!("no response yet, as expected");
            Ok(())
        }
        other => panic!("expected no reply yet, got {other:?}"),
    }
}

/// Pull a number out of the flat JSON the MET message returns.
fn json_u64(json: &str, key: &str) -> Option<u64> {
    let pattern = format!("\"{key}\":");
    let rest = json[json.find(&pattern)? + pattern.len()..].trim_start();
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse().ok()
}

fn register(socket: &mut TcpStream, username: &str) -> io::Result<()> {
    let usr = msg(2, "USR", username);
    send(socket, &usr)?;
    assert_eq!(read_reply(socket, username)?, usr);
    Ok(())
}

// ---------------------------------------------------------------------------------
// Scenarios: one per thread
// ---------------------------------------------------------------------------------

/// TST / USR / empty TST, a chat message to ourselves, and the MET metrics message.
fn valid_flow(address: &str, username: &str) -> io::Result<()> {
    let mut socket = connect(address)?;

    for expected in [
        msg(1, "TST", "test"),
        msg(2, "USR", username),
        msg(3, "TST", ""),
    ] {
        send(&mut socket, &expected)?;
        let response = read_reply(&mut socket, username)?;
        assert_eq!(response, expected);
        info!("received response {:?}", response);
    }

    let chat = msg(4, "MSG", &format!("general {CHAT_CONTENT}"));
    let expected = msg(4, "MSG", &format!("{username} general {CHAT_CONTENT}"));
    send(&mut socket, &chat)?;
    let response = read_reply(&mut socket, username)?;
    assert_eq!(response.length, expected.length);
    assert_eq!(response.message_type, expected.message_type);
    assert_eq!(response.payload, expected.payload);
    info!("received response {:?}", response);

    let met = msg(5, "MET", "");
    send(&mut socket, &met)?;
    let response = read_reply(&mut socket, username)?;
    assert_eq!(response.message_type, "MET");
    assert_eq!(response.id, met.id, "MET reply must carry the request's id");
    let connections = json_u64(&response.payload, "connections_total");
    let messages = json_u64(&response.payload, "messages_received");
    let errors = json_u64(&response.payload, "errors");
    info!("metrics: {}", response.payload);
    assert!(
        connections.is_some_and(|n| n >= 1),
        "bad connections_total in {:?}",
        response.payload
    );
    assert!(
        messages.is_some_and(|n| n >= 4),
        "bad messages_received in {:?}",
        response.payload
    );
    assert!(errors.is_some(), "missing errors in {:?}", response.payload);
    Ok(())
}

/// Messages that arrive in pieces. Uses TST on an unregistered client, so nobody's
/// chat broadcast can show up and spoil the "no reply yet" checks.
fn partial_messages(address: &str) -> io::Result<()> {
    let mut socket = connect(address)?;

    // 1. cut in the middle of the payload: the server must wait, then answer once complete
    let m = msg(20, "TST", "partial payload");
    let bytes = m.to_bytes();
    socket.write_all(&bytes[..15])?; // 12-byte header + 3 payload bytes
    sleep(Duration::from_millis(50));
    info!("wrote first half of the message");
    assert_no_reply(&mut socket)?;
    socket.write_all(&bytes[15..])?;
    assert_eq!(parse_message(&mut socket)?, m);

    // 2. cuts inside the length prefix, the id and the message type
    let m = msg(21, "TST", "split header");
    send_in_pieces(&mut socket, &m.to_bytes(), &[2, 6, 10])?;
    assert_eq!(parse_message(&mut socket)?, m);

    // 3. one byte at a time
    let m = msg(22, "TST", "slow");
    let bytes = m.to_bytes();
    let cuts: Vec<usize> = (1..bytes.len()).collect();
    send_in_pieces(&mut socket, &bytes, &cuts)?;
    assert_eq!(parse_message(&mut socket)?, m);

    // 4. one complete message plus half of the next, in a single write
    let first = msg(23, "TST", "first");
    let second = msg(24, "TST", "second");
    let second_bytes = second.to_bytes();
    let mut burst = first.to_bytes();
    burst.extend(&second_bytes[..7]);
    socket.write_all(&burst)?;
    assert_eq!(parse_message(&mut socket)?, first); // answered right away
    assert_no_reply(&mut socket)?; // the second one is still incomplete
    socket.write_all(&second_bytes[7..])?;
    assert_eq!(parse_message(&mut socket)?, second);
    Ok(())
}

/// Bad messages that get an ERR reply (matching id) and, at least for the first one,
/// keep the connection open.
fn invalid_with_err(address: &str) -> io::Result<()> {
    let mut socket = connect(address)?;

    let invalid_messages = [
        // username empty
        msg(6, "USR", ""),
        // MSG payload is combined -- expect wrong channel error
        msg(7, "MSG", "generalhello"),
    ];

    for sequence in invalid_messages {
        send(&mut socket, &sequence)?;
        let response = parse_message(&mut socket)?;
        info!("received response {:?}", response);
        assert_eq!(response.message_type, "ERR");
        assert_eq!(response.id, sequence.id);
    }
    Ok(())
}

/// Messages after which the server answers with ERR and then closes the connection.
fn invalid_with_drop(address: &str) -> io::Result<()> {
    let drop_messages = [
        // invalid length
        ProtocolMessage {
            length: 2,
            id: 8,
            message_type: "TST".to_string(),
            payload: "test".to_string(),
        },
        // invalid type
        msg(9, "CAT", "test"),
        // send MSG before registering a user
        msg(10, "MSG", "general hello chat"),
    ];

    for invalid_msg in drop_messages {
        let mut socket = connect(address)?;
        send(&mut socket, &invalid_msg)?;

        match parse_message(&mut socket) {
            Ok(m) => info!("received response {:?}", m),
            Err(_) => info!("didn't receive a response"),
        }

        // assert_eq!(response.message_type, "ERR");

        let mut buf = [0u8; 16];
        match socket.read(&mut buf) {
            Ok(0) => info!("server closed the connection"),
            Err(e) if e.kind() == io::ErrorKind::ConnectionReset => {
                info!("server closed the connection")
            }
            other => panic!("expected the server to close the connection, got {other:?}"),
        }
    }
    Ok(())
}

/// Broadcast, sending side: waits until the receiver is registered, then sends a chat
/// message (in two pieces, to exercise partial MSG handling) and checks its own copy.
fn broadcast_sender(address: &str, me: &str, ready: mpsc::Receiver<()>) -> io::Result<()> {
    let mut socket = connect(address)?;
    register(&mut socket, me)?;

    ready.recv_timeout(READ_TIMEOUT).map_err(|e| {
        Error::new(
            io::ErrorKind::TimedOut,
            format!("receiver never became ready: {e}"),
        )
    })?;

    let chat = msg(30, "MSG", &format!("general {CHAT_CONTENT}"));
    info!("write message {:?} (in two pieces)", chat);
    send_in_pieces(&mut socket, &chat.to_bytes(), &[15])?;

    let own_copy = read_reply(&mut socket, me)?;
    assert_eq!(own_copy.message_type, "MSG");
    assert_eq!(own_copy.payload, format!("{me} general {CHAT_CONTENT}"));
    info!("received own copy {:?}", own_copy);
    Ok(())
}

/// Broadcast, receiving side: registers, signals the sender, then waits for the sender's chat message.
fn broadcast_receiver(
    address: &str,
    me: &str,
    sender: &str,
    ready: mpsc::Sender<()>,
) -> io::Result<()> {
    let mut socket = connect(address)?;
    register(&mut socket, me)?;
    ready
        .send(())
        .map_err(|_| Error::new(io::ErrorKind::BrokenPipe, "sender thread is gone"))?;

    let broadcast = read_reply(&mut socket, sender)?;
    assert_eq!(broadcast.message_type, "MSG");
    assert_eq!(
        broadcast.payload,
        format!("{sender} general {CHAT_CONTENT}")
    );
    info!("received broadcast {:?}", broadcast);
    Ok(())
}

// ---------------------------------------------------------------------------------
// Running the threads and timing them
// ---------------------------------------------------------------------------------

thread_local! {
    /// Log output of the job running on this thread. `None` means this is not a job
    /// thread (for example `main`), so log lines go straight to stderr.
    static JOB_LOG: RefCell<Option<Vec<u8>>> = const { RefCell::new(None) };
}

/// A tracing writer that appends to the current thread's buffer instead of printing,
/// so each job's lines stay together and can be printed as one block later.
struct JobLogWriter {
    buffered: bool,
}

impl Write for JobLogWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if !self.buffered {
            return io::stderr().write(buf);
        }
        JOB_LOG.with(|log| match log.borrow_mut().as_mut() {
            Some(buffer) => {
                buffer.extend_from_slice(buf);
                Ok(buf.len())
            }
            None => io::stderr().write(buf),
        })
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct JobLogs;

impl<'a> MakeWriter<'a> for JobLogs {
    type Writer = JobLogWriter;

    fn make_writer(&'a self) -> Self::Writer {
        JobLogWriter { buffered: true }
    }

    // lifecycle events skip the buffer so the timeline shows up live
    fn make_writer_for(&'a self, meta: &tracing::Metadata<'_>) -> Self::Writer {
        JobLogWriter {
            buffered: meta.target() != LIFECYCLE,
        }
    }
}

struct Outcome {
    name: String,
    result: Result<(), String>,
    elapsed: Duration,
    log: String,
}

fn panic_message(p: Box<dyn Any + Send>) -> String {
    if let Some(s) = p.downcast_ref::<&str>() {
        s.to_string()
    } else if let Some(s) = p.downcast_ref::<String>() {
        s.clone()
    } else {
        "panicked".to_string()
    }
}

/// Runs inside the spawned thread, so the clock covers exactly that thread's work,
/// connect included. A failed assertion is caught so the time is still reported.
fn run_timed(name: String, job: impl FnOnce() -> io::Result<()>) -> Outcome {
    JOB_LOG.with(|log| *log.borrow_mut() = Some(Vec::new()));
    let start = Instant::now();
    info!(
        target: LIFECYCLE,
        "[{name}] started",
    );
    let result = match panic::catch_unwind(AssertUnwindSafe(job)) {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(e.to_string()),
        Err(p) => Err(panic_message(p)),
    };
    let elapsed = start.elapsed();
    // the scenario's sockets were closed when `job` returned, just before this line
    info!(
        target: LIFECYCLE,
        "[{name}] finished -- {} after {:.1} ms",
        if result.is_ok() { "PASS" } else { "FAIL" },
        elapsed.as_secs_f64() * 1000.0
    );
    let log = JOB_LOG
        .with(|log| log.borrow_mut().take())
        .unwrap_or_default();
    Outcome {
        name,
        result,
        elapsed,
        log: String::from_utf8_lossy(&log).into_owned(),
    }
}

type Job = Box<dyn FnOnce() -> io::Result<()> + Send>;

fn main() -> io::Result<()> {
    // set up tracing for logging
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(JobLogs)
        .with_ansi(false) // the text is buffered and printed later, so no color codes
        .init();

    let args = Args::parse();
    let address = format!("{}:{}", args.address, args.port);
    let base = args.username;

    let sender_name = format!("{base}-tx");
    let receiver_name = format!("{base}-rx");
    let valid_name = format!("{base}-valid");
    let (ready_tx, ready_rx) = mpsc::channel::<()>();

    let mut jobs: Vec<(String, Job)> = Vec::new();
    let a = address.clone();
    jobs.push((
        "valid-flow".into(),
        Box::new(move || valid_flow(&a, &valid_name)),
    ));
    let a = address.clone();
    jobs.push((
        "partial-msgs".into(),
        Box::new(move || partial_messages(&a)),
    ));
    let a = address.clone();
    jobs.push(("invalid-err".into(), Box::new(move || invalid_with_err(&a))));
    let a = address.clone();
    jobs.push((
        "invalid-drop".into(),
        Box::new(move || invalid_with_drop(&a)),
    ));
    let (a, me) = (address.clone(), sender_name.clone());
    jobs.push((
        "bcast-sender".into(),
        Box::new(move || broadcast_sender(&a, &me, ready_rx)),
    ));
    let (a, me, from) = (address.clone(), receiver_name, sender_name);
    jobs.push((
        "bcast-receiver".into(),
        Box::new(move || broadcast_receiver(&a, &me, &from, ready_tx)),
    ));

    println!(
        "\n---- Running {} concurrent connections against {address} ----\n",
        jobs.len()
    );

    let wall = Instant::now();
    let handles: Vec<_> = jobs
        .into_iter()
        .map(|(name, job)| {
            info!(
                target: LIFECYCLE,
                "[{name}] spawned",
            );
            thread::Builder::new()
                .name(name.clone())
                .spawn(move || run_timed(name, job))
                .expect("failed to spawn thread")
        })
        .collect();

    let outcomes: Vec<Outcome> = handles
        .into_iter()
        .map(|h| h.join().expect("thread failed outside of the test itself"))
        .collect();
    let wall_time = wall.elapsed();

    for o in &outcomes {
        let status = if o.result.is_ok() { "PASS" } else { "FAIL" };
        eprintln!(
            "\n==== {} ({}, {:.1} ms) ====",
            o.name,
            status,
            o.elapsed.as_secs_f64() * 1000.0
        );
        eprint!("{}", o.log);
    }

    println!("\n---- Results ----\n");
    println!("{:<16} {:<6} {:>10}", "thread", "result", "time");
    for o in &outcomes {
        let status = if o.result.is_ok() { "PASS" } else { "FAIL" };
        println!(
            "{:<16} {:<6} {:>7.1} ms",
            o.name,
            status,
            o.elapsed.as_secs_f64() * 1000.0
        );
    }
    println!(
        "\ntotal wall-clock time: {:.1} ms",
        wall_time.as_secs_f64() * 1000.0
    );

    let failures: Vec<&Outcome> = outcomes.iter().filter(|o| o.result.is_err()).collect();
    if failures.is_empty() {
        println!("\n----All tests passed----");
        Ok(())
    } else {
        for f in &failures {
            println!("FAILED {}: {}", f.name, f.result.as_ref().unwrap_err());
        }
        std::process::exit(1);
    }
}
