use std::{
    collections::HashMap,
    sync::{Mutex, atomic::AtomicU64},
};

use crate::{client::Client, map::Map, metric::Metric};

pub struct SharedState {
    pub counter: AtomicU64,
    pub clients: Mutex<HashMap<u64, Client>>,
    pub metrics: Mutex<Metric>,
    pub available_channels: Mutex<Vec<String>>,
    pub map: Mutex<Map>,
}

impl SharedState {
    pub fn new(map_height: u32, map_width: u32) -> SharedState {
        SharedState {
            counter: AtomicU64::new(0),
            clients: Mutex::new(HashMap::new()),
            metrics: Mutex::new(Metric::new()),
            available_channels: Mutex::new(vec!["general".to_string()]),
            map: Mutex::new(Map::new(map_height, map_width)),
        }
    }
}
