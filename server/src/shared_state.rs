use std::{
    collections::HashMap,
    sync::{Mutex, atomic::AtomicU64},
};

use crate::{client::Client, metric::Metric};

pub struct SharedState {
    pub counter: AtomicU64,
    pub clients: Mutex<HashMap<u64, Client>>,
    pub metrics: Mutex<Metric>,
    pub available_channels: Mutex<Vec<String>>,
}

impl SharedState {
    pub fn new() -> SharedState {
        SharedState {
            counter: AtomicU64::new(0),
            clients: Mutex::new(HashMap::new()),
            metrics: Mutex::new(Metric::new()),
            available_channels: Mutex::new(vec!["general".to_string()]),
        }
    }
}
