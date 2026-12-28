//! Several threads feeding one runtime while another thread watches the published snapshot.
//!
//! `Producer` handles are cheap to clone and safe to share; `Runtime::snapshot` never blocks the
//! pipeline, so a reader can poll as often as it likes.
//!
//! Pass `sharded` to route by key instead of round-robin and compare how the work is spread:
//! `cargo run --release --example multi_producer -- sharded`.
//!
//! Run with `cargo run --release --example multi_producer`.

use std::thread;
use std::time::{Duration as StdDuration, Instant};

use accreta::aggregate_set::Schema;
use accreta::aggregates::Count;
use accreta::measures::MeasureId;
use accreta::{BucketLevel, DimensionId, DimensionMask, RollupSnapshot};
use accretart::{Batch, KeySharded, OverloadPolicy, Runtime};
use chrono::{Duration, TimeZone, Utc};

const PRODUCERS: usize = 4;
const BATCHES: usize = 500;
const PER_BATCH: usize = 200;

fn total_samples(snapshot: &RollupSnapshot, day: chrono::DateTime<Utc>) -> u64 {
    snapshot
        .query_range_by_value(
            BucketLevel::Day,
            day,
            day + Duration::days(1),
            MeasureId(0),
            DimensionMask::new().with(DimensionId(0)),
        )
        .map(|groups| {
            groups
                .values()
                .map(|set| set.get::<Count>().map_or(0, |c| c.value()))
                .sum()
        })
        .unwrap_or(0)
}

fn main() {
    let mut builder = Schema::builder();
    builder
        .dimension("service")
        .measure::<f64>("requests")
        .with_any::<Count>();
    let schema = builder.build().expect("a valid schema");

    let sharded = std::env::args().any(|a| a == "sharded");
    let mut runtime = Runtime::builder(schema)
        .workers(4)
        // Slow down producers rather than lose data when the workers fall behind.
        .overload(OverloadPolicy::Block);
    if sharded {
        // Each of the eight services goes to one worker.
        runtime = runtime.partitioner(KeySharded::new());
    }
    let runtime = runtime.build().expect("the runtime starts");
    println!(
        "routing: {}",
        if sharded {
            "key-sharded"
        } else {
            "round-robin"
        }
    );

    let day = Utc.with_ymd_and_hms(2026, 3, 15, 0, 0, 0).unwrap();
    let started = Instant::now();

    let producers: Vec<_> = (0..PRODUCERS)
        .map(|p| {
            let producer = runtime.producer();
            thread::spawn(move || {
                for b in 0..BATCHES {
                    let mut batch = Batch::with_capacity(PER_BATCH);
                    for i in 0..PER_BATCH {
                        let n = (b * PER_BATCH + i) as i64;
                        let ts = day + Duration::seconds(n % 80_000);
                        batch.push(ts, [1.0], [format!("service-{}", (p + i) % 8)]);
                    }
                    producer.submit(batch).expect("the runtime is running");
                }
            })
        })
        .collect();

    // Watch progress from this thread while the producers run.
    let expected = (PRODUCERS * BATCHES * PER_BATCH) as u64;
    while producers.iter().any(|p| !p.is_finished()) {
        thread::sleep(StdDuration::from_millis(100));
        println!(
            "visible so far: {:>7} of {expected}",
            total_samples(&runtime.snapshot(), day)
        );
    }
    for p in producers {
        p.join().unwrap();
    }

    // The producers are done; flush so the final figures and the per-worker counters include
    // everything. The runtime keeps running.
    runtime.flush().expect("the pipeline is healthy");
    let elapsed = started.elapsed();
    let per_worker: Vec<u64> = runtime.worker_stats().iter().map(|w| w.applied).collect();
    println!("samples per worker: {per_worker:?}");
    println!(
        "final: {} of {expected} in {:.2?} ({:.0} samples/s)",
        total_samples(&runtime.snapshot(), day),
        elapsed,
        expected as f64 / elapsed.as_secs_f64(),
    );
    let stats = runtime.stats();
    println!(
        "batches sealed {}, folded {}",
        stats.batches_sealed, stats.batches_folded
    );
}
