use std::collections::BTreeMap;
use std::time::Duration as StdDuration;

use accreta::aggregate_set::Schema;
use accreta::aggregates::{Count, Sum};
use accreta::measures::MeasureId;
use accreta::{BucketLevel, DimensionId, DimensionMask, RollupSnapshot};
use accretart::{
    Batch, KeySharded, ManualClock, Observation, OverloadPolicy, Partitioner, Runtime,
    RuntimeBuilder, RuntimeStats, SubmitError,
};
use chrono::{DateTime, Duration, TimeZone, Utc};
use std::sync::Arc;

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

fn accounted(s: &RuntimeStats) -> u64 {
    s.applied + s.late_folded + s.expired + s.malformed + s.future_rejected + s.cardinality_rejected
}

fn one(ts: DateTime<Utc>, host: &str) -> Batch {
    let mut b = Batch::new();
    b.push(ts, [1.0], [host]);
    b
}

fn busy_workers(runtime: &Runtime) -> usize {
    runtime
        .worker_stats()
        .iter()
        .filter(|w| w.applied > 0)
        .count()
}

#[test]
fn key_sharding_keeps_a_series_on_one_worker_where_round_robin_spreads_it() {
    for (partitioner_is_sharded, expected_busy) in [(true, 1), (false, 4)] {
        let b = builder().workers(4);
        let runtime = if partitioner_is_sharded {
            b.partitioner(KeySharded::new()).build().unwrap()
        } else {
            b.build().unwrap()
        };
        let producer = runtime.producer();
        for i in 0..100 {
            producer
                .submit(one(t(10, 0) + Duration::seconds(i), "web-1"))
                .unwrap();
        }
        runtime.flush().unwrap();
        assert_eq!(
            busy_workers(&runtime),
            expected_busy,
            "sharded: {partitioner_is_sharded}"
        );
        assert_eq!(totals(&runtime.snapshot())["web-1"], (100.0, 100));
        let _ = runtime.shutdown();
    }
}

#[test]
fn many_series_are_split_across_workers_with_exact_totals() {
    let runtime = builder()
        .workers(4)
        .partitioner(KeySharded::new())
        .build()
        .unwrap();
    let producer = runtime.producer();

    // 400 series, five samples each, shuffled together into 20 batches of 100.
    let mut samples = Vec::new();
    for round in 0..5 {
        for host in 0..400 {
            samples.push((round, host));
        }
    }
    for chunk in samples.chunks(100) {
        let mut batch = Batch::new();
        for &(round, host) in chunk {
            batch.push(
                t(10, 0) + Duration::seconds(round),
                [1.0],
                [format!("host-{host}")],
            );
        }
        producer.submit(batch).unwrap();
    }
    runtime.flush().unwrap();

    let all = totals(&runtime.snapshot());
    assert_eq!(all.len(), 400);
    assert!(all.values().all(|&(sum, count)| sum == 5.0 && count == 5));

    let per_worker: Vec<u64> = runtime.worker_stats().iter().map(|w| w.applied).collect();
    assert_eq!(per_worker.iter().sum::<u64>(), 2000);
    assert!(per_worker.iter().all(|&n| n > 0), "{per_worker:?}");

    let stats = runtime.stats();
    assert_eq!(stats.submitted_samples, 2000);
    // Each submitted batch touches several workers, so it becomes several queued batches.
    assert!(stats.submitted_batches > 20);
    assert_eq!(accounted(&stats), stats.submitted_samples);
    let _ = runtime.shutdown();
}

#[test]
fn sharding_on_selected_dimensions_keeps_related_series_together() {
    let mut schema = Schema::builder();
    schema
        .dimension("host")
        .dimension("region")
        .measure("value")
        .with::<Sum<f64>>();
    let schema = schema.build().unwrap();

    let runtime = Runtime::builder(schema)
        .workers(4)
        .partitioner(KeySharded::by_dimensions([DimensionId(0)]))
        .build()
        .unwrap();
    let mut batch = Batch::new();
    for region in 0..20 {
        // One host, twenty regions: twenty series, all sharing the sharded dimension.
        batch.push(
            t(10, 0),
            [1.0],
            ["web-1".to_string(), format!("region-{region}")],
        );
    }
    runtime.producer().submit(batch).unwrap();
    runtime.flush().unwrap();
    assert_eq!(busy_workers(&runtime), 1);
    let _ = runtime.shutdown();
}

#[test]
fn a_partly_refused_submit_returns_only_what_was_refused() {
    let runtime = Runtime::builder(schema())
        .workers(2)
        .queue_capacity(1)
        .overload(OverloadPolicy::Reject)
        .partitioner(KeySharded::new())
        .build()
        .unwrap();
    let producer = runtime.producer();

    let (mut accepted, mut refused, mut partial) = (0u64, 0u64, 0u64);
    for i in 0..3_000 {
        let mut batch = Batch::new();
        for host in 0..6 {
            batch.push(
                t(10, 0) + Duration::seconds(i % 3_000),
                [1.0],
                [format!("host-{host}")],
            );
        }
        let sent = batch.len() as u64;
        match producer.submit(batch) {
            Ok(()) => accepted += sent,
            Err(SubmitError::Full(returned)) => {
                let back = returned.len() as u64;
                assert!(back <= sent);
                if back < sent {
                    partial += 1;
                }
                accepted += sent - back;
                refused += back;
            }
            Err(SubmitError::ShutDown(_)) => panic!("runtime shut down early"),
        }
    }

    let finished = runtime.shutdown();
    let s = finished.stats;
    assert_eq!(s.submitted_samples, accepted);
    assert_eq!(s.rejected_samples, refused);
    assert_eq!(accepted + refused, 18_000);
    assert_eq!(accounted(&s), accepted);
    // With two one-slot queues and every submit touching both, some are accepted in part.
    assert!(partial > 0, "expected some submits to be accepted in part");
}

/// Picks two series names that the sharding sends to different workers.
fn two_series_on_different_workers() -> (String, String) {
    let sharded = KeySharded::new();
    let first = "series-0".to_string();
    let shard_of = |name: &str| {
        let obs = Observation::new(t(10, 0), [1.0], [name]);
        sharded.shard(&obs, 2)
    };
    let home = shard_of(&first);
    let other = (1..)
        .map(|i| format!("series-{i}"))
        .find(|name| shard_of(name) != home)
        .unwrap();
    (first, other)
}

#[test]
fn a_quiet_shard_holds_the_watermark_back_until_it_is_idle() {
    let (busy, quiet) = two_series_on_different_workers();
    let clock = Arc::new(ManualClock::starting_at(t(12, 0)));
    let runtime = builder()
        .workers(2)
        .partitioner(KeySharded::new())
        .close_levels([BucketLevel::Minute])
        .allowed_lateness(StdDuration::ZERO)
        .idle_timeout(Some(StdDuration::from_secs(5)))
        .clock(clock.clone())
        .build()
        .unwrap();
    let updates = runtime.subscribe();
    let producer = runtime.producer();

    producer
        .submit(one(t(10, 0) + Duration::seconds(30), &quiet))
        .unwrap();
    producer.submit(one(t(10, 10), &busy)).unwrap();
    runtime.flush().unwrap();
    // The shard that has only seen 10:00:30 decides.
    assert_eq!(runtime.watermark(), Some(t(10, 0) + Duration::seconds(30)));
    assert!(updates.try_recv().is_err());

    // The quiet shard says nothing for longer than the idle timeout; the busy one carries on.
    clock.advance(StdDuration::from_secs(6));
    producer
        .submit(one(t(10, 10) + Duration::seconds(5), &busy))
        .unwrap();
    runtime.flush().unwrap();
    assert_eq!(runtime.watermark(), Some(t(10, 10) + Duration::seconds(5)));
    let update = updates.try_recv().expect("the quiet shard's minute closes");
    assert_eq!(update.closed.len(), 1);

    let _ = runtime.shutdown();
}

/// A custom partitioner that routes by sample but ignores the data: everything to the last worker.
struct AllToLast;

impl Partitioner for AllToLast {
    fn granularity(&self) -> accretart::Granularity {
        accretart::Granularity::Sample
    }

    fn select(&self, workers: usize) -> usize {
        workers - 1
    }
}

#[test]
fn a_custom_sample_level_partitioner_is_honored() {
    let runtime = builder().workers(3).partitioner(AllToLast).build().unwrap();
    let mut batch = Batch::new();
    for i in 0..30 {
        batch.push(
            t(10, 0) + Duration::seconds(i),
            [1.0],
            [format!("host-{i}")],
        );
    }
    runtime.producer().submit(batch).unwrap();
    runtime.flush().unwrap();
    let applied: Vec<u64> = runtime.worker_stats().iter().map(|w| w.applied).collect();
    assert_eq!(applied, [0, 0, 30]);
    let _ = runtime.shutdown();
}
