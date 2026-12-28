//! The smallest useful program: write from one thread and read while the runtime keeps running.
//!
//! `flush` waits until everything submitted so far is visible; `snapshot` is then a lock-free
//! read. There is no need to stop the runtime to read from it, and you can keep submitting.
//!
//! Run with `cargo run --example basic`.

use std::ops::Range;

use accreta::aggregate_set::Schema;
use accreta::aggregates::{Count, Sum};
use accreta::measures::MeasureId;
use accreta::{BucketLevel, DimensionId, DimensionMask, RollupSnapshot};
use accretart::{Batch, Runtime};
use chrono::{DateTime, Duration, TimeZone, Utc};

/// One sample per second per host for the given seconds after `start`.
fn samples(start: DateTime<Utc>, seconds: Range<i64>) -> Batch {
    let mut batch = Batch::with_capacity(2 * seconds.clone().count());
    for second in seconds {
        let ts = start + Duration::seconds(second);
        batch.push(ts, [100.0 + (second % 10) as f64], ["web-1"]);
        batch.push(ts, [200.0 + (second % 5) as f64], ["web-2"]);
    }
    batch
}

/// Print the mean response time per host over the hour containing `at`.
fn report(snapshot: &RollupSnapshot, at: DateTime<Utc>) {
    let hour = BucketLevel::Hour.truncate(at);
    let per_host = snapshot
        .query_range_by_value(
            BucketLevel::Hour,
            hour,
            hour + Duration::hours(1),
            MeasureId(0),
            DimensionMask::new().with(DimensionId(0)),
        )
        .expect("the query is valid");

    let mut hosts: Vec<_> = per_host.into_iter().collect();
    hosts.sort_by(|a, b| a.0.cmp(&b.0));
    for (key, set) in hosts {
        let sum = set.get::<Sum<f64>>().unwrap().value();
        let count = set.get::<Count>().unwrap().value();
        println!(
            "  {:<6} {count:>5} samples, mean {:.1} ms",
            key[0],
            sum / count as f64
        );
    }
}

fn main() {
    // One dimension (the host) and one measure (the response time), summed and counted.
    let mut builder = Schema::builder();
    builder
        .dimension("host")
        .measure("response_ms")
        .with::<Sum<f64>>()
        .with_any::<Count>();
    let schema = builder.build().expect("a valid schema");

    let runtime = Runtime::builder(schema)
        .workers(2)
        .build()
        .expect("the runtime starts");
    let producer = runtime.producer();
    let start = Utc.with_ymd_and_hms(2026, 3, 15, 10, 0, 0).unwrap();

    // Write ten minutes of data, then read it. The runtime stays up.
    producer
        .submit(samples(start, 0..600))
        .expect("the batch is accepted");
    runtime.flush().expect("the pipeline is healthy");
    println!("after ten minutes of data:");
    report(&runtime.snapshot(), start);

    // Keep writing and read again; the new snapshot includes the new data.
    producer
        .submit(samples(start, 600..1200))
        .expect("the batch is accepted");
    runtime.flush().expect("the pipeline is healthy");
    println!("after twenty minutes:");
    report(&runtime.snapshot(), start);

    println!("{} samples applied", runtime.stats().applied);

    // Dropping the runtime shuts it down. `runtime.shutdown()` does the same and also returns the
    // final snapshot and counters, which matters when the end of the input is the point.
}
