use std::io::IsTerminal;

use clap::Parser;
use client::{
    input::poll_chat,
    network::{self, Args, Command, NetworkEvent},
    render,
    world::World,
};
use common::message::MsgType;
use common::payload::CHAT_CHANNEL;
use macroquad::prelude::*;
use macroquad::window::Conf;
use tokio::sync::mpsc::{channel, unbounded_channel};
use tracing_subscriber::EnvFilter;

fn conf() -> Conf {
    Conf {
        window_title: "Drone Simulator".to_owned(),
        window_width: 900,
        window_height: 900,
        window_resizable: true,
        ..Default::default()
    }
}

#[macroquad::main(conf)]
async fn main() {
    // set up tracing for logging
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .init();

    let args = Args::parse();

    let (cmd_tx, cmd_rx) = unbounded_channel::<Command>();
    let (event_tx, mut event_rx) = channel::<NetworkEvent>(64);

    let username = args.username.clone();

    // running network task in a separate thread to avoid blocking GUI
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("failed to build tokio runtime");
        rt.block_on(network::run_network(args, cmd_rx, event_tx));
    });

    let mut world = World::default();
    let assets = render::Assets::load().await;

    cmd_tx.send((MsgType::Usr, username.clone())).ok();

    let mut since_pos_sent = 0.0_f32;
    loop {
        // Input and simulation
        let dt = get_frame_time();

        // Drain everything the network received since the last frame
        while let Ok(ev) = event_rx.try_recv() {
            if world.to_state(ev).is_err() {
                return; // close GUI if disconnects
            }
        }

        if let Some(text) = poll_chat(&mut world.chat, dt) {
            cmd_tx
                .send((MsgType::Msg, format!("{CHAT_CHANNEL} {text}")))
                .ok();
        }

        world.update(dt);

        // Send POS at a fixed rate (~20 Hz), not every frame
        since_pos_sent += dt;
        if since_pos_sent >= 0.05 {
            since_pos_sent -= 0.05;
            if let Some(payload) = world.pos_payload() {
                cmd_tx.send((MsgType::Pos, payload.to_string())).ok();
            }
        }

        // Draw
        clear_background(BLACK);
        render::draw(&world, &assets, username.clone());
        next_frame().await;
    }
}
