use std::sync::atomic::AtomicU64;

#[derive(Default)]
pub struct Metrics {
    pub requests: AtomicU64,
    pub loads_started: AtomicU64,
    pub coalesced_hits: AtomicU64,
    pub successes: AtomicU64,
    pub failures: AtomicU64,
}
