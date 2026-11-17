use std::{
    collections::HashMap,
    sync::{
        Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU32, AtomicU64},
    },
};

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
}

impl SharedState {
    pub fn new(map_height: f32, map_width: f32) -> SharedState {
        SharedState {
            next_client_id: AtomicU64::new(0),
            clients: Mutex::new(HashMap::new()),
            metrics: Mutex::new(Metric::new()),
            available_channels: Mutex::new(vec!["general".to_string()]),
            map: Mutex::new(Map::new(map_height, map_width)),
            next_drone_id: AtomicU32::new(1),
        }
    }
}
