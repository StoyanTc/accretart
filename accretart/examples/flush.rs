//! Read your own writes: `flush` makes everything submitted so far visible right now.
//!
//! The runtime publishes on a timer, so a snapshot taken straight after `submit` can be behind.
//! Here the timers are set to ten seconds to make that obvious: nothing shows up until `flush`.
//! `flush` also delivers the period updates the new data triggers, so they can be read without
//! waiting.
//!
//! Run with `cargo run --example flush`.

use std::time::Duration as StdDuration;

use accreta::aggregate_set::Schema;
use accreta::aggregates::Count;
use accreta::measures::MeasureId;
use accreta::{BucketLevel, DimensionId, DimensionMask, RollupSnapshot};
use accretart::{Batch, Runtime};
use chrono::{DateTime, Duration, TimeZone, Utc};

fn samples_in_day(snapshot: &RollupSnapshot, day: DateTime<Utc>) -> u64 {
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
        .dimension("host")
        .measure::<f64>("value")
        .with_any::<Count>();
    let schema = builder.build().expect("a valid schema");

    // One worker keeps the watermark simple. With several, the slowest worker decides.
    let runtime = Runtime::builder(schema)
        .workers(1)
        .close_levels([BucketLevel::Minute])
        .allowed_lateness(StdDuration::from_secs(5))
        // Publish every ten seconds, so only `flush` can make data visible in this example.
        .seal_interval(StdDuration::from_secs(10))
        .snapshot_interval(StdDuration::from_secs(10))
        .build()
        .expect("the runtime starts");
    let updates = runtime.subscribe();
    let producer = runtime.producer();

    let day = Utc.with_ymd_and_hms(2026, 3, 15, 0, 0, 0).unwrap();
    let start = day + Duration::hours(10);

    // Three batches: 10:00:00 to 10:01:30, 100 samples each.
    for part in 0..3 {
        let mut batch = Batch::new();
        for i in 0..100 {
            batch.push(
                start + Duration::seconds(part * 30 + i % 30),
                [1.0],
                ["web-1"],
            );
        }
        producer.submit(batch).expect("accepted");
    }

    println!("submitted 300 samples");
    println!(
        "visible before flush: {}",
        samples_in_day(&runtime.snapshot(), day)
    );

    runtime.flush().expect("the pipeline is healthy");
    println!(
        "visible after flush:  {}",
        samples_in_day(&runtime.snapshot(), day)
    );

    // The data reached 10:01:29, so with five seconds of lateness minute 10:00 is complete.
    // The flush already delivered that update: `try_recv` needs no waiting.
    match updates.try_recv() {
        Ok(update) => {
            for period in update.closed {
                println!(
                    "closed {} (watermark {:?})",
                    period.start.format("%H:%M"),
                    update.watermark
                );
            }
        }
        Err(_) => println!("no period has closed yet"),
    }

    // Flush is a barrier, not a shutdown: the minute that is still open stays open.
    println!("periods closed so far: {}", runtime.stats().periods_closed);
}
