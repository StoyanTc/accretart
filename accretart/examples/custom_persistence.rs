//! Implementing a persistence backend: the whole seam is two small traits.
//!
//! `Persistence` opens one `LogWriter` per worker and replays what earlier runs wrote. A backend
//! only stores and returns opaque byte records, in order; accretart owns their format. Here a
//! wrapper adds counters around the bundled `MemoryLog`. A real backend would write to a database,
//! a message queue or object storage instead.
//!
//! Run with `cargo run --example custom_persistence`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use accreta::Schema;
use accreta::aggregates::Sum;
use accretart::{
    Batch, LogWriter, MemoryLog, Persistence, PersistenceError, ReplayReport, Runtime,
};
use chrono::{TimeZone, Utc};

#[derive(Default)]
struct Counts {
    records: AtomicU64,
    bytes: AtomicU64,
    syncs: AtomicU64,
}

/// Counts what passes through, and otherwise delegates.
struct CountingLog {
    inner: MemoryLog,
    counts: Arc<Counts>,
}

struct CountingWriter {
    inner: Box<dyn LogWriter>,
    counts: Arc<Counts>,
}

impl Persistence for CountingLog {
    fn open_writer(
        &self,
        worker: usize,
        schema: &Schema,
    ) -> Result<Box<dyn LogWriter>, PersistenceError> {
        Ok(Box::new(CountingWriter {
            inner: self.inner.open_writer(worker, schema)?,
            counts: self.counts.clone(),
        }))
    }

    fn replay(
        &self,
        schema: &Schema,
        visit: &mut dyn FnMut(&[u8]) -> Result<(), PersistenceError>,
    ) -> Result<ReplayReport, PersistenceError> {
        self.inner.replay(schema, visit)
    }
}

impl LogWriter for CountingWriter {
    fn append(&mut self, record: &[u8]) -> Result<(), PersistenceError> {
        self.counts.records.fetch_add(1, Ordering::Relaxed);
        self.counts
            .bytes
            .fetch_add(record.len() as u64, Ordering::Relaxed);
        self.inner.append(record)
    }

    fn sync(&mut self) -> Result<(), PersistenceError> {
        self.counts.syncs.fetch_add(1, Ordering::Relaxed);
        self.inner.sync()
    }
}

fn main() {
    let mut builder = Schema::builder();
    builder
        .dimension("host")
        .measure("value")
        .with::<Sum<f64>>();
    let schema = builder.build().expect("a valid schema");

    let storage = MemoryLog::new();
    let counts = Arc::new(Counts::default());
    let backend = || CountingLog {
        inner: storage.clone(),
        counts: counts.clone(),
    };

    let t0 = Utc.with_ymd_and_hms(2026, 3, 15, 10, 0, 0).unwrap();
    {
        let runtime = Runtime::builder(schema.clone())
            .workers(2)
            .persistence(backend())
            .build()
            .expect("the runtime starts");
        let producer = runtime.producer();
        for i in 0..4 {
            let mut batch = Batch::new();
            for s in 0..25 {
                batch.push(t0 + chrono::Duration::seconds(i * 25 + s), [1.0], ["web-1"]);
            }
            producer.submit(batch).expect("accepted");
        }
        runtime.flush().expect("durable");
    }
    println!(
        "wrote {} records, {} bytes, {} syncs",
        counts.records.load(Ordering::Relaxed),
        counts.bytes.load(Ordering::Relaxed),
        counts.syncs.load(Ordering::Relaxed)
    );

    let restarted = Runtime::builder(schema)
        .workers(2)
        .persistence(backend())
        .build()
        .expect("the log is replayed");
    println!(
        "restarted with {} observations recovered from {} records",
        restarted.stats().recovered_samples,
        restarted.stats().recovered_batches
    );
}
