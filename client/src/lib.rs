use std::io::{IsTerminal, stderr};

use tracing_subscriber::EnvFilter;

pub mod connection;
pub mod flight;
pub mod network;
pub mod udp;

pub fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(stderr)
        .with_ansi(stderr().is_terminal())
        .init();
}

pub fn username_width<'a>(names: impl Iterator<Item = &'a str>) -> usize {
    names
        .map(|s| s.chars().count())
        .fold("USERNAME".len(), usize::max)
}
