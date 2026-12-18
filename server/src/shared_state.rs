use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, PoisonError,
        atomic::{AtomicU32, AtomicU64},
    },
};

use tokio::net::UdpSocket;
use tracing::error;

use crate::{client::Client, metric::Metric};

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
    pub next_drone_id: AtomicU32,
    pub udp_socket: OnceLock<Arc<UdpSocket>>, // OnceLock is used to allow UDP socket to be assigned later after SharedState instance has already been initialized
}

impl Default for SharedState {
    fn default() -> Self {
        Self::new()
    }
}

impl SharedState {
    pub fn new() -> SharedState {
        SharedState {
            next_client_id: AtomicU64::new(0),
            clients: Mutex::new(HashMap::new()),
            metrics: Mutex::default(),
            next_drone_id: AtomicU32::new(1),
            udp_socket: OnceLock::new(),
        }
    }
}
