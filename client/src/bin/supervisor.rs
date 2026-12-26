use std::{
    collections::BTreeMap,
    error::Error,
    io,
    time::{Duration, Instant},
};

use clap::Parser;
use client::{
    network::{ConnectionArgs, NetworkEvent, SessionError, run_network},
    username_width,
};
use common::{
    SUPERVISOR_USERNAME,
    logic::DroneStatus,
    message::{MsgType, SHUTDOWN_TIMEOUT, is_newer},
    payload::{LstPayload, PosPayload, SttPayload},
};
use tokio::{sync::mpsc, time::timeout};

struct Drone {
    username: String,
    status: DroneStatus,
    position: Option<Position>,
}

struct Position {
    x: f32,
    y: f32,
    received_at: Instant,
    sequence: u32,
}

type Fleet = BTreeMap<u32, Drone>;

fn update(fleet: &mut Fleet, id: u32, status: DroneStatus, username: Option<String>) {
    if status == DroneStatus::Disconnected {
        fleet.remove(&id);
    } else if let Some(drone) = fleet.get_mut(&id) {
        drone.status = status;
        if let Some(name) = username {
            drone.username = name;
        }
    } else {
        fleet.insert(
            id,
            Drone {
                username: username.unwrap_or_else(|| "unknown".into()),
                status,
                position: None,
            },
        );
    }
}

fn format_age(age: Duration) -> String {
    let seconds = age.as_secs();
    match seconds {
        0 => format!("{} ms ago", age.as_millis()),
        1..60 => format!("{seconds} s ago"),
        60..3600 => format!("{} min ago", seconds / 60),
        _ => format!("{} h ago", seconds / 3600),
    }
}

fn show_table<'a>(drones: impl IntoIterator<Item = (&'a u32, &'a Drone)> + Clone) {
    let width = username_width(drones.clone().into_iter().map(|(_, d)| d.username.as_str()));
    let row = |id: &str, name: &str, status: &str, position: &str, last_update: &str| {
        println!("{id:<10}  {name:<width$}  {status:<9}  {position:<16}  {last_update}");
    };
    row("ID", "USERNAME", "STATUS", "POSITION", "LAST UPDATE");
    for (id, drone) in drones {
        let (position, last_update) = match &drone.position {
            Some(pos) => (
                format!("({:.2}, {:.2})", pos.x, pos.y),
                format_age(pos.received_at.elapsed()),
            ),
            None => ("unknown".into(), "-".into()),
        };
        row(
            &id.to_string(),
            &drone.username,
            &drone.status.to_string(),
            &position,
            &last_update,
        );
    }
}

fn query(fleet: &Fleet, line: &str) {
    let mut parts = line.split_whitespace();
    let Some(command) = parts.next() else { return };
    match (
        command.to_ascii_lowercase().as_str(),
        parts.next(),
        parts.next(),
    ) {
        ("lst", None, None) if fleet.is_empty() => println!("No drones connected"),
        ("lst", None, None) => show_table(fleet),
        ("show", Some(value), None) => match value.parse::<u32>() {
            Ok(id) => match fleet.get_key_value(&id) {
                Some(entry) => show_table([entry]),
                None => eprintln!("Unknown drone {value}"),
            },
            Err(_) => eprintln!("Invalid drone ID"),
        },
        _ => eprintln!("Use lst or show <id>"),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    client::init_tracing();

    let args = ConnectionArgs::parse().with_username(SUPERVISOR_USERNAME);
    let (commands, rx) = mpsc::unbounded_channel();
    let (tx, mut events) = mpsc::channel(64);
    let network = tokio::spawn(run_network(args, rx, tx));

    // A pending terminal read must not hold up shutdown on server disconnect.
    let (input, mut lines) = mpsc::channel(8);
    std::thread::spawn(move || {
        for line in io::stdin().lines() {
            if input.blocking_send(line).is_err() {
                break;
            }
        }
    });
    let mut fleet = Fleet::new();
    let mut seeded = false;
    let interrupt = tokio::signal::ctrl_c();
    tokio::pin!(interrupt);
    loop {
        tokio::select! {
            _ = &mut interrupt => break,
            line = lines.recv(), if seeded => match line {
                Some(line) => query(&fleet, &line?),
                None => break,
            },
            event = events.recv() => {
                let msg = match event {
                    Some(NetworkEvent::Registered(_)) => {
                        let _ = commands.send((MsgType::Lst, String::new()));
                        continue;
                    }
                    Some(NetworkEvent::Message(msg)) => msg,
                    Some(NetworkEvent::Disconnected(SessionError::Closed)) => {
                        println!("{}", SessionError::Closed);
                        break;
                    }
                    Some(NetworkEvent::Disconnected(reason)) => return Err(format!("Supervisor disconnected: {reason}").into()),
                    None => return Err("Network task stopped".into()),
                };
                match msg.message_type {
                    MsgType::Lst => {
                        let list: LstPayload = serde_json::from_str(&msg.payload)?;
                        fleet.retain(|id, _| list.contains_key(id));
                        for (id, (name, status)) in list { update(&mut fleet, id, status, Some(name)); }
                        seeded = true;
                    }
                    MsgType::Stt => {
                        let status: SttPayload = msg.payload.parse()?;
                        update(&mut fleet, status.drone_id, status.status, status.username);
                    }
                    MsgType::Pos => {
                        if let Ok(pos) = msg.payload.parse::<PosPayload>()
                            && let Some(drone) = fleet.get_mut(&pos.drone_id)
                            && drone.position.as_ref().is_none_or(|last| is_newer(msg.id, last.sequence))
                        {
                            drone.position = Some(Position {
                                x: pos.x,
                                y: pos.y,
                                received_at: Instant::now(),
                                sequence: msg.id,
                            });
                        }
                    }
                    MsgType::Err => return Err(msg.payload.into()),
                    _ => {}
                }
            }
        }
    }
    drop(commands);
    drop(events);
    timeout(SHUTDOWN_TIMEOUT, network).await??;
    Ok(())
}
