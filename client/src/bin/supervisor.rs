use std::{
    collections::BTreeMap,
    error::Error,
    io,
    path::PathBuf,
    time::{Duration, Instant},
};

use clap::Parser;
use client::{
    connection::{DEFAULT_ADDR, DEFAULT_CERT_PATH},
    network::{Args, NetworkEvent, run_network},
};
use common::{
    SUPERVISOR_USERNAME,
    logic::DroneStatus,
    message::{MsgType, is_newer},
    payload::{PosPayload, SttPayload},
};
use tokio::{sync::mpsc, time::timeout};

#[derive(Parser)]
struct Cli {
    #[arg(value_name = "HOST:PORT", default_value = DEFAULT_ADDR)]
    addr: String,
    #[arg(short, long, default_value = DEFAULT_CERT_PATH)]
    cert: PathBuf,
}

struct Drone {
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

fn update(fleet: &mut Fleet, id: u32, status: DroneStatus) {
    if status == DroneStatus::Disconnected {
        fleet.remove(&id);
    } else {
        fleet
            .entry(id)
            .and_modify(|d| d.status = status)
            .or_insert(Drone {
                status,
                position: None,
            });
    }
}

fn show(id: u32, drone: &Drone) {
    match &drone.position {
        Some(pos) => println!(
            "{id} {} ({}, {}) age {} ms",
            drone.status,
            pos.x,
            pos.y,
            pos.received_at.elapsed().as_millis()
        ),
        None => println!("{id} {} unknown", drone.status),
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
        ("fleet", None, None) => {
            if fleet.is_empty() {
                println!("No drones connected");
            }
            for (&id, drone) in fleet {
                show(id, drone);
            }
        }
        ("show", Some(value), None) => match value.parse::<u32>() {
            Ok(id) if fleet.contains_key(&id) => show(id, &fleet[&id]),
            Ok(_) => eprintln!("Unknown drone {value}"),
            Err(_) => eprintln!("Invalid drone ID"),
        },
        _ => eprintln!("Use fleet or show <id>"),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let cli = Cli::parse();
    let args = Args {
        username: SUPERVISOR_USERNAME.into(),
        addr: cli.addr,
        cert: cli.cert,
    };
    let (commands, rx) = mpsc::unbounded_channel();
    let (tx, mut events) = mpsc::channel(64);
    let network = tokio::spawn(run_network(args, rx, tx));
    commands.send((MsgType::Usr, SUPERVISOR_USERNAME.into()))?;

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
                    Some(NetworkEvent::Message(msg)) => msg,
                    Some(NetworkEvent::Disconnected(reason)) => return Err(format!("Supervisor disconnected: {reason:?}").into()),
                    None => return Err("Network task stopped".into()),
                };
                match msg.message_type {
                    MsgType::Usr => {
                        commands.send((MsgType::Lst, String::new()))?;
                    }
                    MsgType::Lst => {
                        let list: BTreeMap<u32, DroneStatus> = serde_json::from_str(&msg.payload)?;
                        fleet.retain(|id, _| list.contains_key(id));
                        for (id, status) in list { update(&mut fleet, id, status); }
                        seeded = true;
                    }
                    MsgType::Stt => {
                        let status: SttPayload = msg.payload.parse()?;
                        update(&mut fleet, status.drone_id, status.status);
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
    timeout(Duration::from_secs(2), network).await??;
    Ok(())
}
