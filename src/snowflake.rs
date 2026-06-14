use std::{hint::spin_loop, time::SystemTime};

const EPOCH_MS: u64 = 1_767_225_600_000; // 2026-01-01T00:00:00Z

pub struct IdGenerator {
    last_timestamp: u64,
    sequence: u64,
    worker_id: u16,
}

impl IdGenerator {
    pub fn new() -> Self {
        Self {
            last_timestamp: 0,
            sequence: 0,
            worker_id: 29,
        }
    }

    pub fn generate_id(&mut self) -> u64 {
        let mut now_ms = curr_millis();
        while (now_ms < self.last_timestamp)
            || ((now_ms == self.last_timestamp) && self.sequence == 4095)
        {
            spin_loop();
            now_ms = curr_millis();
        }

        if now_ms > self.last_timestamp {
            self.sequence = 0;
        } else {
            self.sequence = self.sequence + 1;
        }

        self.last_timestamp = now_ms;
        ((now_ms - EPOCH_MS) << 22) | ((self.worker_id as u64) << 12) | self.sequence
    }
}

fn curr_millis() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .expect("Clock before Unix Epoch")
        .as_millis() as u64
}
