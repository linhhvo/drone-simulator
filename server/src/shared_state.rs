use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, PoisonError,
        atomic::{AtomicU32, AtomicU64},
    },
};

use common::payload::CHAT_CHANNEL;
use tokio::net::UdpSocket;
use tracing::error;

use crate::{client::Client, map::Map, metric::Metric};

pub trait LockExt<T> {
    fn lock_or_recover(&self) -> MutexGuard<'_, T>;
}

impl<T> LockExt<T> for Mutex<T> {
    fn lock_or_recover(&self) -> MutexGuard<'_, T> {
        self.lock()
            .unwrap_or_else(|poisoned: PoisonError<MutexGuard<'_, T>>| {
                error!("mutex was poisoned by a panicking task, recovering");
                poisoned.into_inner()
            })
    }
}

pub struct SharedState {
    pub next_client_id: AtomicU64,
    pub clients: Mutex<HashMap<u64, Client>>,
    pub metrics: Mutex<Metric>,
    pub available_channels: Mutex<Vec<String>>,
    pub map: Mutex<Map>,
    pub next_drone_id: AtomicU32,
    pub udp_socket: OnceLock<Arc<UdpSocket>>, // OnceLock is used to allow UDP socket to be assigned later after SharedState instance has already been initialized
}

impl SharedState {
    pub fn new(map_height: f32, map_width: f32) -> SharedState {
        SharedState {
            next_client_id: AtomicU64::new(0),
            clients: Mutex::new(HashMap::new()),
            metrics: Mutex::new(Metric::new()),
            available_channels: Mutex::new(vec![CHAT_CHANNEL.to_string()]),
            map: Mutex::new(Map::new(map_height, map_width)),
            next_drone_id: AtomicU32::new(1),
            udp_socket: OnceLock::new(),
        }
    }
}
