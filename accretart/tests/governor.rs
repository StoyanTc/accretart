use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::thread;
use std::time::{Duration as StdDuration, Instant};

use accreta::aggregate_set::Schema;
use accreta::aggregates::{Count, Sum};
use accreta::measures::MeasureId;
use accreta::{BucketLevel, DimensionId, DimensionMask, Retention, RollupSnapshot};
use accretart::{
    Batch, BuildError, CardinalityPolicy, ManualClock, Runtime, RuntimeBuilder, RuntimeStats,
};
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

fn builder() -> RuntimeBuilder {
    Runtime::builder(schema())
        .seal_interval(StdDuration::from_millis(10))
        .snapshot_interval(StdDuration::from_millis(10))
        .governor_interval(StdDuration::from_millis(10))
}

fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + StdDuration::from_secs(5);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(StdDuration::from_millis(2));
    }
}

/// Per-host (sum, count) over the whole day containing `day`.
fn day_totals(snapshot: &RollupSnapshot, day: DateTime<Utc>) -> BTreeMap<String, (f64, u64)> {
    let start = BucketLevel::Day.truncate(day);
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
            (
                key[0].clone(),
                (
                    set.get::<Sum<f64>>().unwrap().value(),
                    set.get::<Count>().unwrap().value(),
                ),
            )
        })
        .collect()
}

/// Every submitted sample ends up in exactly one of these.
fn accounted(s: &RuntimeStats) -> u64 {
    s.applied + s.late_folded + s.expired + s.malformed + s.future_rejected + s.cardinality_rejected
}

fn batch_of(samples: &[(DateTime<Utc>, f64, &str)]) -> Batch {
    let mut b = Batch::new();
    for &(ts, v, host) in samples {
        b.push(ts, [v], [host]);
    }
    b
}

#[test]
fn timestamps_beyond_the_skew_limit_are_rejected_and_cannot_move_the_watermark() {
    // The wall clock reads 12:00, and ten minutes of skew are allowed.
    let clock = Arc::new(ManualClock::starting_at(t(12, 0)));
    let runtime = builder()
        .workers(1)
        .close_levels([BucketLevel::Minute])
        .allowed_lateness(StdDuration::ZERO)
        .max_future_skew(Some(StdDuration::from_secs(600)))
        .clock(clock)
        .build()
        .unwrap();

    runtime
        .producer()
        .submit(batch_of(&[
            (t(10, 0), 1.0, "a"),
            (t(12, 10), 2.0, "a"), // exactly at the limit: kept
            (t(12, 10) + Duration::seconds(1), 4.0, "a"), // one second too far: refused
            (Utc.with_ymd_and_hms(2090, 1, 1, 0, 0, 0).unwrap(), 8.0, "a"),
        ]))
        .unwrap();

    // The watermark follows the newest *accepted* timestamp, not the bogus ones.
    wait_until("the watermark to settle", || {
        runtime.watermark() == Some(t(12, 10))
    });
    let finished = runtime.shutdown();
    assert_eq!(finished.stats.future_rejected, 2);
    assert_eq!(finished.stats.applied, 2);
    assert_eq!(day_totals(finished.snapshot(), t(12, 0))["a"], (3.0, 2));
}

#[test]
fn new_dimension_values_overflow_once_the_limit_is_reached() {
    let runtime = builder()
        .workers(3)
        .max_dimension_values(3)
        .cardinality_policy(CardinalityPolicy::overflow())
        .build()
        .unwrap();
    let producer = runtime.producer();
    for round in 0..5 {
        let mut batch = Batch::new();
        for host in 0..10 {
            batch.push(
                t(10, 0) + Duration::seconds(round),
                [1.0],
                [format!("host-{host}")],
            );
        }
        producer.submit(batch).unwrap();
    }

    let finished = runtime.shutdown();
    let totals = day_totals(finished.snapshot(), t(10, 0));
    // Exactly three values were admitted, wherever they happened to arrive first, and every
    // sample of the other seven hosts was folded into the overflow group.
    assert_eq!(totals.len(), 4, "{totals:?}");
    assert_eq!(totals["__other__"], (35.0, 35));
    assert_eq!(totals.values().map(|t| t.1).sum::<u64>(), 50);
    assert_eq!(finished.stats.cardinality_overflowed, 35);
    assert_eq!(accounted(&finished.stats), finished.stats.submitted_samples);
}

#[test]
fn the_reject_policy_drops_samples_that_would_exceed_the_limit() {
    let runtime = builder()
        .workers(1)
        .max_dimension_values(2)
        .cardinality_policy(CardinalityPolicy::Reject)
        .build()
        .unwrap();
    runtime
        .producer()
        .submit(batch_of(&[
            (t(10, 0), 1.0, "a"),
            (t(10, 0), 1.0, "b"),
            (t(10, 0), 1.0, "c"),
            (t(10, 1), 1.0, "a"),
            (t(10, 1), 1.0, "b"),
            (t(10, 1), 1.0, "c"),
        ]))
        .unwrap();

    let finished = runtime.shutdown();
    let totals = day_totals(finished.snapshot(), t(10, 0));
    assert_eq!(totals.keys().cloned().collect::<Vec<_>>(), ["a", "b"]);
    assert_eq!(totals["a"], (2.0, 2));
    assert_eq!(finished.stats.cardinality_rejected, 2);
    assert_eq!(accounted(&finished.stats), finished.stats.submitted_samples);
}

#[test]
fn the_limit_is_global_across_workers_and_producers() {
    let runtime = builder()
        .workers(4)
        .max_dimension_values(5)
        .cardinality_policy(CardinalityPolicy::Reject)
        .build()
        .unwrap();
    let mut handles = Vec::new();
    for p in 0..4 {
        let producer = runtime.producer();
        handles.push(thread::spawn(move || {
            for i in 0..50 {
                let mut batch = Batch::new();
                batch.push(t(10, 0), [1.0], [format!("p{p}-host-{i}")]);
                producer.submit(batch).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let finished = runtime.shutdown();
    let totals = day_totals(finished.snapshot(), t(10, 0));
    assert_eq!(totals.len(), 5);
    assert_eq!(finished.stats.cardinality_rejected, 195);
    assert_eq!(accounted(&finished.stats), 200);
}

#[test]
fn invalid_limits_are_refused_when_building() {
    let unknown = Runtime::builder(schema())
        .max_values_for(DimensionId(5), 10)
        .build();
    assert!(matches!(unknown, Err(BuildError::UnknownDimension(5))));
    let zero = Runtime::builder(schema()).max_dimension_values(0).build();
    assert!(matches!(zero, Err(BuildError::ZeroCapacity(_))));
    let zero_budget = Runtime::builder(schema()).max_groups(0).build();
    assert!(matches!(
        zero_budget,
        Err(BuildError::ZeroCapacity("max_groups"))
    ));
}

#[test]
fn exceeding_the_budget_sheds_resolution_but_keeps_the_totals() {
    let tier = Retention::new()
        .keep(BucketLevel::Second, Duration::minutes(5))
        .keep(BucketLevel::Minute, Duration::minutes(30));
    let runtime = builder()
        .workers(1)
        .max_groups(100)
        .shed_tiers([tier])
        .build()
        .unwrap();

    // One sample a minute for two hours.
    let mut batch = Batch::new();
    for minute in 0..120 {
        batch.push(t(10, 0) + Duration::minutes(minute), [1.0], ["a"]);
    }
    runtime.producer().submit(batch).unwrap();

    wait_until("the first shed tier", || runtime.stats().sheds >= 1);
    let snapshot = runtime.snapshot();
    assert!(snapshot.bucket_count(BucketLevel::Second) <= 6);
    assert!(snapshot.bucket_count(BucketLevel::Minute) <= 31);
    // Detail went; the totals did not.
    assert_eq!(day_totals(&snapshot, t(10, 0))["a"], (120.0, 120));
    wait_until("the groups gauge", || {
        let s = runtime.stats();
        s.groups > 0 && s.groups <= 100
    });
    assert!(!runtime.stats().under_pressure);
    let _ = runtime.shutdown();
}

#[test]
fn pressure_freezes_new_values_and_lifts_when_the_load_falls() {
    // Every level keeps only the last minute, so a sample far in the future ages out the rest.
    let mut retention = Retention::new();
    for level in BucketLevel::ALL {
        retention = retention.keep(level, Duration::minutes(1));
    }
    let runtime = builder()
        .workers(1)
        .retention(retention)
        .max_groups(50)
        .cardinality_policy(CardinalityPolicy::Reject)
        .max_future_skew(None)
        .build()
        .unwrap();
    let producer = runtime.producer();

    // Twenty hosts at every level is well over the budget of 50 groups.
    let mut first = Batch::new();
    for host in 0..20 {
        first.push(t(10, 0), [1.0], [format!("host-{host}")]);
    }
    producer.submit(first).unwrap();
    wait_until("pressure", || runtime.stats().under_pressure);

    // A brand-new value is refused; a known one is not.
    producer
        .submit(batch_of(&[(t(10, 0), 1.0, "new-1")]))
        .unwrap();
    wait_until("the refusal", || runtime.stats().cardinality_rejected == 1);

    // A sample over a year later ages everything else out of the history.
    let later = t(10, 0) + Duration::days(400);
    producer
        .submit(batch_of(&[(later, 7.0, "host-0")]))
        .unwrap();
    wait_until("pressure to lift", || !runtime.stats().under_pressure);

    // With the pressure gone, new values are admitted again.
    producer.submit(batch_of(&[(later, 5.0, "new-2")])).unwrap();
    let finished = runtime.shutdown();
    let totals = day_totals(finished.snapshot(), later);
    assert_eq!(
        totals.keys().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from(["host-0".to_string(), "new-2".to_string()])
    );
    assert_eq!(finished.stats.cardinality_rejected, 1);
    assert_eq!(accounted(&finished.stats), finished.stats.submitted_samples);
}
