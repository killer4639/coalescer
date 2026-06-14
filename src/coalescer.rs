use crate::error::LoadError;
use crate::metric::Metrics;
use crate::store::{Message, MessageStore};
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

pub struct Coalescer {
    in_flight: Arc<Mutex<HashMap<u64, Shared<BoxFuture<'static, Result<Message, LoadError>>>>>>,
    metrics: Arc<Metrics>,
    store: Arc<MessageStore>,
}

impl Coalescer {
    pub fn new(store: Arc<MessageStore>) -> Self {
        Self {
            in_flight: Arc::new(Mutex::new(HashMap::new())),
            metrics: store.metrics.clone(),
            store,
        }
    }

    pub async fn get_or_load(&self, key: u64) -> Result<Message, LoadError> {
        let future = {
            let mut in_flight = self.in_flight.lock().unwrap();

            if let Some(future) = in_flight.get(&key) {
                self.metrics.coalesced_hits.fetch_add(1, Ordering::Relaxed);
                future.clone()
            } else {
                let store = self.store.clone();
                let future = async move { store.fetch().await }.boxed().shared();

                in_flight.insert(key, future.clone());
                future
            }
        };

        let result = future.clone().await;
        self.remove_completed(key, &future);
        result
    }

    fn remove_completed(
        &self,
        key: u64,
        completed: &Shared<BoxFuture<'static, Result<Message, LoadError>>>,
    ) {
        let mut in_flight = self.in_flight.lock().unwrap();

        if in_flight
            .get(&key)
            .is_some_and(|current| current.ptr_eq(completed))
        {
            in_flight.remove(&key);
        }
    }
}
