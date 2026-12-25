use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Metric {
    pub connections_total: u32,
    pub messages_received: u32,
    pub errors: u32,
}

impl Metric {
    pub fn add_connection(&mut self) {
        self.connections_total += 1
    }

    pub fn add_message(&mut self) {
        self.messages_received += 1
    }

    pub fn add_error_event(&mut self) {
        self.errors += 1
    }
}
