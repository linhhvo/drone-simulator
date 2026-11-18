use std::io::{self, Error, ErrorKind::InvalidData};

use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct Metric {
    pub connections_total: u32,
    pub messages_received: u32,
    pub errors: u32,
}

impl Default for Metric {
    fn default() -> Self {
        Self::new()
    }
}

impl Metric {
    pub fn new() -> Metric {
        Metric {
            connections_total: 0,
            messages_received: 0,
            errors: 0,
        }
    }

    pub fn add_connection(&mut self) {
        self.connections_total += 1
    }

    pub fn add_message(&mut self) {
        self.messages_received += 1
    }

    pub fn add_error_event(&mut self) {
        self.errors += 1
    }

    pub fn to_string(&self) -> io::Result<String> {
        serde_json::to_string(self)
            .map_err(|_| Error::new(InvalidData, "failed to serialize metrics"))
    }
}
