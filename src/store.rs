use std::sync::atomic::Ordering;
use std::{sync::Arc, time::Duration};

use crate::error::LoadError;
use crate::metric::Metrics;

#[derive(Clone, Debug)]
pub struct Message {
    pub id: u64,
}

pub struct MessageStore {
    pub metrics: Arc<Metrics>,
}

impl MessageStore {
    pub fn new(metrics: Arc<Metrics>) -> Self {
        Self { metrics }
    }
    pub async fn fetch(&self) -> Result<Message, LoadError> {
        self.metrics.loads_started.fetch_add(1, Ordering::Relaxed);

        let delay_ms = rand::random::<u64>() % 151 + 50;
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;

        Ok(Message { id: rand::random() })
    }
}
