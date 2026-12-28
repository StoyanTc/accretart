use std::collections::BTreeMap;
use std::sync::Arc;
use std::thread;
use std::time::{Duration as StdDuration, Instant};

use accreta::aggregate_set::Schema;
use accreta::aggregates::{Count, Sum};
use accreta::measures::MeasureId;
use accreta::{BucketLevel, DimensionId, DimensionMask, RollupSnapshot};
use accretart::{Batch, CloseReason, FlushError, Period, Runtime, RuntimeBuilder};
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

fn t(h: u32, m: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 3, 15, h, m, 0).unwrap()
}

/// A runtime that would not publish anything for ten seconds on its own, so whatever shows up
/// before then was put there by `flush`.
fn slow() -> RuntimeBuilder {
    Runtime::builder(schema())
        .seal_interval(StdDuration::from_secs(10))
        .snapshot_interval(StdDuration::from_secs(10))
}

fn totals(snapshot: &RollupSnapshot) -> BTreeMap<String, (f64, u64)> {
    let day = BucketLevel::Day.truncate(t(0, 0));
    snapshot
        .query_range_by_value(
            BucketLevel::Day,
            day,
            day + Duration::days(1),
            MeasureId(0),
            DimensionMask::new().with(DimensionId(0)),
        )
        .unwrap()
        .into_iter()
        .map(|(k, set)| {
            (
                k[0].clone(),
                (
                    set.get::<Sum<f64>>().unwrap().value(),
                    set.get::<Count>().unwrap().value(),
                ),
            )
        })
        .collect()
}

fn batch_of(samples: &[(DateTime<Utc>, f64)]) -> Batch {
    let mut b = Batch::new();
    for &(ts, v) in samples {
        b.push(ts, [v], ["a"]);
    }
    b
}

fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + StdDuration::from_secs(5);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(StdDuration::from_millis(2));
    }
}

#[test]
fn flush_makes_everything_submitted_so_far_visible() {
    let runtime = slow().workers(4).build().unwrap();
    let mut expected = 0u64;
    for round in 1..=3u64 {
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let producer = runtime.producer();
                thread::spawn(move || {
                    for i in 0..50 {
                        let mut batch = Batch::new();
                        for j in 0..10 {
                            batch.push(t(10, 0) + Duration::seconds(i * 10 + j), [1.0], ["a"]);
                        }
                        producer.submit(batch).unwrap();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        expected += 4 * 50 * 10;

        // Nothing has been published yet: the intervals are ten seconds long.
        assert!(totals(&runtime.snapshot()).get("a").map_or(0, |t| t.1) < expected);
        runtime.flush().unwrap();
        assert_eq!(
            totals(&runtime.snapshot())["a"],
            (expected as f64, expected),
            "round {round}"
        );
        let stats = runtime.stats();
        assert_eq!(stats.applied, expected);
        assert_eq!(stats.batches_folded, stats.batches_sealed);
    }
    let _ = runtime.shutdown();
}

#[test]
fn flush_delivers_period_updates_before_it_returns() {
    let runtime = slow()
        .workers(1)
        .close_levels([BucketLevel::Minute])
        .allowed_lateness(StdDuration::from_secs(5))
        .build()
        .unwrap();
    let updates = runtime.subscribe();
    runtime
        .producer()
        .submit(batch_of(&[
            (t(10, 0) + Duration::seconds(10), 4.0),
            (t(10, 1) + Duration::seconds(30), 1.0),
        ]))
        .unwrap();

    runtime.flush().unwrap();

    // No waiting: the update is already in the subscription.
    let update = updates
        .try_recv()
        .expect("flush should have delivered the close");
    assert_eq!(update.reason, CloseReason::Watermark);
    assert_eq!(
        update.closed,
        vec![Period {
            level: BucketLevel::Minute,
            start: t(10, 0)
        }]
    );
    assert_eq!(runtime.watermark(), update.watermark);
    let _ = runtime.shutdown();
}

#[test]
fn flush_is_not_a_shutdown() {
    let runtime = slow()
        .workers(2)
        .close_levels([BucketLevel::Minute])
        .allowed_lateness(StdDuration::from_secs(5))
        .build()
        .unwrap();
    let updates = runtime.subscribe();
    let producer = runtime.producer();

    producer
        .submit(batch_of(&[(t(10, 0) + Duration::seconds(10), 1.0)]))
        .unwrap();
    runtime.flush().unwrap();
    // The minute is still open: flushing does not close periods by end of input.
    assert!(updates.try_recv().is_err());

    // The runtime keeps accepting data and can be flushed again.
    producer
        .submit(batch_of(&[(t(10, 0) + Duration::seconds(20), 2.0)]))
        .unwrap();
    runtime.flush().unwrap();
    assert_eq!(totals(&runtime.snapshot())["a"], (3.0, 2));

    let finished = runtime.shutdown();
    assert_eq!(finished.panicked_threads, 0);
    let last = updates.into_iter().last().expect("end-of-input close");
    assert_eq!(last.reason, CloseReason::EndOfInput);
}

#[test]
fn flushing_an_idle_runtime_returns_promptly_and_changes_nothing() {
    let runtime = slow().workers(3).build().unwrap();
    runtime.flush().unwrap();
    runtime.flush().unwrap();
    let stats = runtime.stats();
    assert_eq!(stats.batches_sealed, 0);
    assert_eq!(stats.batches_folded, 0);
    assert!(totals(&runtime.snapshot()).is_empty());
    let _ = runtime.shutdown();
}

#[test]
fn concurrent_flushes_all_complete() {
    let runtime = Arc::new(slow().workers(4).build().unwrap());
    let flushers: Vec<_> = (0..4)
        .map(|_| {
            let runtime = runtime.clone();
            thread::spawn(move || {
                for _ in 0..25 {
                    runtime.flush().unwrap();
                }
            })
        })
        .collect();

    let producer = runtime.producer();
    for i in 0..200 {
        producer
            .submit(batch_of(&[(t(10, 0) + Duration::seconds(i), 1.0)]))
            .unwrap();
    }
    for f in flushers {
        f.join().unwrap();
    }

    runtime.flush().unwrap();
    assert_eq!(totals(&runtime.snapshot())["a"], (200.0, 200));
    let runtime = Arc::try_unwrap(runtime).ok().expect("flushers are done");
    let _ = runtime.shutdown();
}

#[test]
fn a_stuck_subscriber_makes_flush_time_out_and_draining_it_lets_the_flush_finish() {
    let runtime = slow()
        .workers(1)
        .close_levels([BucketLevel::Minute])
        .allowed_lateness(StdDuration::ZERO)
        .subscription_capacity(1)
        .build()
        .unwrap();
    let updates = runtime.subscribe();
    let producer = runtime.producer();

    // Each flush closes one more minute, so it announces one more update. Nobody reads them.
    producer
        .submit(batch_of(&[(t(10, 0), 1.0), (t(10, 1), 1.0)]))
        .unwrap();
    runtime.flush().unwrap(); // announces minute 10:00; the channel (capacity 1) is now full
    producer.submit(batch_of(&[(t(10, 2), 1.0)])).unwrap();

    // This flush needs to announce minute 10:01, and the folder blocks on the full channel.
    assert_eq!(
        runtime.flush_timeout(StdDuration::from_millis(300)),
        Err(FlushError::Timeout)
    );

    // Reading the subscription unblocks the folder, and the flush completes in the background.
    let first = updates.recv_timeout(StdDuration::from_secs(5)).unwrap();
    assert_eq!(first.closed.len(), 1);
    runtime.flush().unwrap();
    let second = updates.recv_timeout(StdDuration::from_secs(5)).unwrap();
    assert_eq!(second.closed.len(), 1);
    wait_until("both minutes to be reported", || {
        runtime.stats().periods_closed == 2
    });
    let _ = runtime.shutdown();
}
