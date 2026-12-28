//! Closed and revised periods: how a consumer learns that a minute is complete, and what happens
//! when a straggler arrives afterwards.
//!
//! A worker's watermark trails its newest event time by the allowed lateness (five seconds here),
//! so minute 10:00 closes once data stamped 10:01:05 or later has been seen. A sample for 10:00
//! that shows up after that is still counted; the minute is reported again as *revised*.
//!
//! Each step ends with `flush`, which waits until the pipeline has folded what was submitted and
//! delivered the resulting updates. That keeps the output in the order things happen, without
//! guessing how long to sleep.
//!
//! Run with `cargo run --example period_close`.

use std::thread;
use std::time::Duration as StdDuration;

use accreta::aggregate_set::Schema;
use accreta::aggregates::{Count, Sum};
use accreta::measures::MeasureId;
use accreta::{BucketLevel, DimensionId, DimensionMask, RollupSnapshot};
use accretart::{Batch, CloseReason, Period, Runtime};
use chrono::{DateTime, Duration, TimeZone, Utc};

fn minute_total(snapshot: &RollupSnapshot, period: Period) -> (f64, u64) {
    let groups = snapshot
        .query_range_by_value(
            period.level,
            period.start,
            period.end(),
            MeasureId(0),
            DimensionMask::new().with(DimensionId(0)),
        )
        .expect("the query is valid");
    groups.values().fold((0.0, 0), |(sum, count), set| {
        (
            sum + set.get::<Sum<f64>>().map_or(0.0, |s| s.value()),
            count + set.get::<Count>().map_or(0, |c| c.value()),
        )
    })
}

fn main() {
    let mut builder = Schema::builder();
    builder
        .dimension("host")
        .measure("value")
        .with::<Sum<f64>>()
        .with_any::<Count>();
    let schema = builder.build().expect("a valid schema");

    let runtime = Runtime::builder(schema)
        .workers(1)
        .close_levels([BucketLevel::Minute])
        .allowed_lateness(StdDuration::from_secs(5))
        .seal_interval(StdDuration::from_millis(10))
        .snapshot_interval(StdDuration::from_millis(10))
        .build()
        .expect("the runtime starts");

    // The consumer runs on its own thread and ends when the runtime shuts down.
    let updates = runtime.subscribe();
    let consumer = thread::spawn(move || {
        for update in updates {
            for period in &update.closed {
                let (sum, count) = minute_total(&update.snapshot, *period);
                let why = match update.reason {
                    CloseReason::Watermark => "watermark passed it",
                    CloseReason::EndOfInput => "end of input",
                };
                println!(
                    "closed  {}  sum {sum:>6.1} over {count} samples ({why})",
                    period.start.format("%H:%M"),
                );
            }
            for period in &update.revised {
                let (sum, count) = minute_total(&update.snapshot, *period);
                println!(
                    "revised {}  sum {sum:>6.1} over {count} samples (a late sample arrived)",
                    period.start.format("%H:%M"),
                );
            }
        }
    });

    let producer = runtime.producer();
    let at = |minute: i64, second: i64| -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 15, 10, 0, 0).unwrap()
            + Duration::minutes(minute)
            + Duration::seconds(second)
    };
    let send = |samples: &[(DateTime<Utc>, f64)]| {
        let mut batch = Batch::new();
        for &(ts, value) in samples {
            batch.push(ts, [value], ["web-1"]);
        }
        producer.submit(batch).expect("accepted");
        runtime.flush().expect("the pipeline is healthy");
    };

    for minute in 0..4 {
        send(&[(at(minute, 10), 10.0), (at(minute, 40), 20.0)]);
    }
    // A straggler for 10:00, long after that minute closed.
    send(&[(at(0, 45), 5.0)]);

    // Minute 10:03 is still open. Reading never needs a shutdown, but here the end of the input is
    // the point: shutting down reports the last open minute as closed.
    let _ = runtime.shutdown();
    consumer.join().unwrap();
}
