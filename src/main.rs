use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use coalescer::coalescer::Coalescer;
use coalescer::error::LoadError;
use coalescer::metric::Metrics;
use coalescer::store::MessageStore;
use rand::random;
use tokio::sync::mpsc::{self, Receiver};

const WORKERS: usize = 500;
const QUEUE_CAPACITY: usize = 10_000;
const KEY_SPACE: u64 = 100;
const REPORT_INTERVAL: Duration = Duration::from_secs(1);

#[tokio::main]
async fn main() {
    let metrics = Arc::new(Metrics::default());
    let store = Arc::new(MessageStore::new(metrics.clone()));
    let coalescer = Arc::new(Coalescer::new(store));

    load_test(coalescer, metrics).await;
}

async fn load_test(coalescer: Arc<Coalescer>, metrics: Arc<Metrics>) {
    let (sender, receiver) = mpsc::channel(QUEUE_CAPACITY);
    let receiver = Arc::new(tokio::sync::Mutex::new(receiver));

    for _ in 0..WORKERS {
        let receiver = receiver.clone();
        let coalescer = coalescer.clone();
        let metrics = metrics.clone();

        tokio::spawn(async move {
            worker_loop(receiver, coalescer, metrics).await;
        });
    }

    {
        let metrics = metrics.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(REPORT_INTERVAL).await;
                print_metrics(&metrics);
            }
        });
    }

    loop {
        let key = random::<u64>() % KEY_SPACE;
        sender.send(key).await.unwrap();
    }
}

async fn worker_loop(
    receiver: Arc<tokio::sync::Mutex<Receiver<u64>>>,
    coalescer: Arc<Coalescer>,
    metrics: Arc<Metrics>,
) {
    loop {
        let Some(key) = receiver.lock().await.recv().await else {
            break;
        };

        run_request(key, coalescer.clone(), metrics.clone()).await;
    }
}

async fn run_request(key: u64, coalescer: Arc<Coalescer>, metrics: Arc<Metrics>) {
    metrics.requests.fetch_add(1, Ordering::Relaxed);

    match coalescer.get_or_load(key).await {
        Ok(_) => {
            metrics.successes.fetch_add(1, Ordering::Relaxed);
        }
        Err(LoadError::Error(_)) => {
            metrics.failures.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn print_metrics(metrics: &Metrics) {
    println!(
        "requests={} loads_started={} coalesced_hits={} successes={} failures={}",
        metrics.requests.load(Ordering::Relaxed),
        metrics.loads_started.load(Ordering::Relaxed),
        metrics.coalesced_hits.load(Ordering::Relaxed),
        metrics.successes.load(Ordering::Relaxed),
        metrics.failures.load(Ordering::Relaxed),
    );
}
