use std::collections::HashMap;
use std::thread;

use accreta::aggregate_set::Schema;
use accreta::aggregates::{Count, Sum};
use accreta::measures::MeasureId;
use accreta::{BucketLevel, DimensionId, DimensionMask, Retention, RollupSnapshot};
use accretart::{Batch, OverloadPolicy, Runtime, SubmitError};
use chrono::{DateTime, Duration, TimeZone, Utc};

fn schema() -> Schema {
    let mut builder = Schema::builder();
    builder
        .dimension("host")
        .measure("value")
        .with::<Sum<f64>>()
        .with_any::<Count>();
    builder.build().unwrap()
}

fn midnight() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 3, 15, 0, 0, 0).unwrap()
}

/// Per-host (sum, count) over the whole day of `midnight()`.
fn day_totals(snapshot: &RollupSnapshot) -> HashMap<String, (f64, u64)> {
    let start = midnight();
    snapshot
        .query_range_by_value(
            BucketLevel::Day,
            start,
            start + Duration::days(1),
            MeasureId(0),
            DimensionMask::new().with(DimensionId(0)),
        )
        .unwrap()
        .into_iter()
        .map(|(key, set)| {
            let sum = set.get::<Sum<f64>>().unwrap().value();
            let count = set.get::<Count>().unwrap().value();
            (key[0].clone(), (sum, count))
        })
        .collect()
}

#[test]
fn concurrent_producers_are_merged_by_value_across_workers() {
    const PRODUCERS: usize = 4;
    const BATCHES: usize = 50;
    const PER_BATCH: usize = 20;
    let hosts = ["a", "b", "c"];

    let runtime = Runtime::builder(schema())
        .workers(3)
        .engine_retention(Retention::new().keep(BucketLevel::Second, Duration::hours(2)))
        .build()
        .unwrap();

    let mut expected: HashMap<String, (f64, u64)> = HashMap::new();
    let mut handles = Vec::new();
    for p in 0..PRODUCERS {
        let producer = runtime.producer();
        for i in 0..BATCHES * PER_BATCH {
            let host = hosts[(i + p) % hosts.len()].to_string();
            let e = expected.entry(host).or_default();
            e.0 += ((i + p) % 7) as f64;
            e.1 += 1;
        }
        handles.push(thread::spawn(move || {
            let mut n = 0usize;
            for _ in 0..BATCHES {
                let mut batch = Batch::with_capacity(PER_BATCH);
                for _ in 0..PER_BATCH {
                    let host = hosts[(n + p) % hosts.len()];
                    let ts = midnight() + Duration::seconds((n % 3600) as i64);
                    batch.push(ts, [((n + p) % 7) as f64], [host]);
                    n += 1;
                }
                producer.submit(batch).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let closed = runtime.shutdown();
    assert_eq!(closed.panicked_threads, 0);
    assert_eq!(closed.stats.apply_errors, 0);
    assert_eq!(
        closed.stats.submitted_samples,
        (PRODUCERS * BATCHES * PER_BATCH) as u64
    );
    assert_eq!(closed.stats.applied, closed.stats.submitted_samples);
    assert_eq!(day_totals(closed.snapshot()), expected);
}

#[test]
fn samples_older_than_the_worker_window_still_reach_coarse_levels() {
    let runtime = Runtime::builder(schema())
        .workers(1)
        .seal_interval(std::time::Duration::from_millis(10))
        .engine_retention(Retention::new().keep(BucketLevel::Second, Duration::minutes(1)))
        .build()
        .unwrap();
    let producer = runtime.producer();

    let late = midnight() + Duration::hours(10);
    let newer = midnight() + Duration::hours(12) + Duration::minutes(30);

    // Two seconds-buckets half an hour apart: once the worker prunes, the earlier one falls out
    // of the one-minute window and the engine's cutoff moves past it.
    let mut first = Batch::new();
    first.push(newer - Duration::minutes(30), [5.0], ["a"]);
    first.push(newer, [20.0], ["a"]);
    producer.submit(first).unwrap();

    // The engine only treats data as late once a prune has actually removed something, and the
    // worker prunes right after each seal. Wait for that before sending the old sample.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while runtime.stats().batches_sealed == 0 {
        assert!(std::time::Instant::now() < deadline, "worker never sealed");
        thread::sleep(std::time::Duration::from_millis(5));
    }

    let mut second = Batch::new();
    second.push(late, [10.0], ["a"]);
    producer.submit(second).unwrap();

    let closed = runtime.shutdown();
    assert_eq!(closed.stats.late_folded, 1);
    assert_eq!(day_totals(closed.snapshot())["a"], (35.0, 3));

    let hour = closed
        .snapshot()
        .query_range_by_value(
            BucketLevel::Hour,
            late,
            late + Duration::hours(1),
            MeasureId(0),
            DimensionMask::new().with(DimensionId(0)),
        )
        .unwrap();
    let sum = hour[&vec!["a".to_string()]]
        .get::<Sum<f64>>()
        .unwrap()
        .value();
    assert_eq!(sum, 10.0);
}

#[test]
fn reject_policy_accounts_for_every_sample() {
    let runtime = Runtime::builder(schema())
        .workers(1)
        .queue_capacity(1)
        .overload(OverloadPolicy::Reject)
        .build()
        .unwrap();
    let producer = runtime.producer();

    let (mut accepted, mut refused) = (0u64, 0u64);
    for i in 0..500 {
        let mut batch = Batch::new();
        for j in 0..5 {
            batch.push(midnight() + Duration::seconds(i * 5 + j), [1.0], ["a"]);
        }
        match producer.submit(batch) {
            Ok(()) => accepted += 5,
            Err(SubmitError::Full(returned)) => {
                assert_eq!(returned.len(), 5);
                refused += 5;
            }
            Err(SubmitError::ShutDown(_)) => panic!("runtime closed early"),
        }
    }

    let closed = runtime.shutdown();
    let s = closed.stats;
    assert_eq!(s.submitted_samples, accepted);
    assert_eq!(s.rejected_samples, refused);
    assert_eq!(accepted + refused, 2500);
    assert_eq!(
        s.applied + s.late_folded + s.expired + s.malformed,
        accepted
    );
    assert_eq!(
        day_totals(closed.snapshot()).get("a").map_or(0, |t| t.1),
        accepted
    );
}

#[test]
fn drop_newest_policy_counts_what_it_discards() {
    let runtime = Runtime::builder(schema())
        .workers(1)
        .queue_capacity(1)
        .overload(OverloadPolicy::DropNewest)
        .build()
        .unwrap();
    let producer = runtime.producer();
    for i in 0..500 {
        let mut batch = Batch::new();
        batch.push(midnight() + Duration::seconds(i), [1.0], ["a"]);
        producer.submit(batch).unwrap();
    }
    let closed = runtime.shutdown();
    let s = closed.stats;
    assert_eq!(s.submitted_samples + s.dropped_samples, 500);
    assert_eq!(
        day_totals(closed.snapshot()).get("a").map_or(0, |t| t.1),
        s.submitted_samples
    );
}

#[test]
fn submitting_after_shutdown_returns_the_batch() {
    let runtime = Runtime::builder(schema()).workers(2).build().unwrap();
    let producer = runtime.producer();
    let _ = runtime.shutdown();

    let mut batch = Batch::new();
    batch.push(midnight(), [1.0], ["a"]);
    match producer.submit(batch) {
        Err(SubmitError::ShutDown(returned)) => assert_eq!(returned.len(), 1),
        other => panic!("expected Closed, got {other:?}"),
    }
}

#[test]
fn malformed_samples_are_counted_and_do_not_stop_the_worker() {
    let runtime = Runtime::builder(schema()).workers(1).build().unwrap();
    let producer = runtime.producer();

    let mut batch = Batch::new();
    batch.push(midnight(), [1.0], ["a"]);
    batch.push(midnight(), [1.0], ["a", "extra-dimension"]);
    batch.push(midnight(), [2.0], ["a"]);
    producer.submit(batch).unwrap();

    let closed = runtime.shutdown();
    assert_eq!(closed.stats.malformed, 1);
    assert_eq!(day_totals(closed.snapshot())["a"], (3.0, 2));
}

#[test]
fn snapshots_become_visible_while_running() {
    let runtime = Runtime::builder(schema())
        .workers(2)
        .seal_interval(std::time::Duration::from_millis(10))
        .snapshot_interval(std::time::Duration::from_millis(10))
        .build()
        .unwrap();
    let producer = runtime.producer();
    let mut batch = Batch::new();
    batch.push(midnight(), [5.0], ["a"]);
    producer.submit(batch).unwrap();

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if day_totals(&runtime.snapshot()).get("a").map(|t| t.1) == Some(1) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "snapshot never published"
        );
        thread::sleep(std::time::Duration::from_millis(5));
    }
    let _ = runtime.shutdown();
}
