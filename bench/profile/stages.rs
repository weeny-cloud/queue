//! Compile-time instrumentation for the Linux benchmark. Each scope measures wall time.
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

pub struct Metric {
    count: AtomicU64,
    ns: AtomicU64,
    buckets: [AtomicU64; 32],
}
impl Metric {
    const fn new() -> Self {
        Self {
            count: AtomicU64::new(0),
            ns: AtomicU64::new(0),
            buckets: [const { AtomicU64::new(0) }; 32],
        }
    }
    pub fn observe(&self, start: Instant) {
        let ns = start.elapsed().as_nanos() as u64;
        self.count.fetch_add(1, Relaxed);
        self.ns.fetch_add(ns, Relaxed);
        let bucket = (u64::BITS - (ns / 1000).leading_zeros()).min(31);
        self.buckets[bucket as usize].fetch_add(1, Relaxed);
    }
}
macro_rules! metrics {
    ($($name:ident),*) => {
        $(pub static $name: Metric = Metric::new();)*
        fn dump() {
            let mut out = serde_json::Map::new();
            $(out.insert(stringify!($name).to_string(), serde_json::json!({
                "calls": $name.count.load(Relaxed),
                "ns": $name.ns.load(Relaxed),
                "buckets": $name.buckets.each_ref().map(|a| a.load(Relaxed))
            }));)*
            eprintln!("WQ_PROFILE {}", serde_json::Value::Object(out));
        }
    };
}
metrics!(
    SIGN,
    DECODE,
    ENCODE,
    DISPATCH_WAIT,
    SEND,
    RECEIVE,
    DELETE,
    APPEND,
    COMPACT
);
pub fn install() -> std::io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut sig = signal(SignalKind::user_defined1())?;
    tokio::spawn(async move {
        while sig.recv().await.is_some() {
            dump();
        }
    });
    Ok(())
}
