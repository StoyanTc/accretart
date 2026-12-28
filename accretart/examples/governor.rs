//! Protecting the pipeline from bad input and unbounded growth.
//!
//! Three independent safeguards, each shown against the misbehavior it exists for:
//!
//! 1. the future-skew limit, against timestamps that would drag the watermark far ahead;
//! 2. the per-dimension value limit, against identifiers that never repeat;
//! 3. the group budget, against history that outgrows its memory.
//!
//! Run with `cargo run --example governor`.

use std::thread;
use std::time::{Duration as StdDuration, Instant};

use accreta::aggregate_set::Schema;
use accreta::aggregates::Count;
use accreta::measures::MeasureId;
use accreta::{BucketLevel, DimensionId, DimensionMask, Retention};
use accretart::{Batch, CardinalityPolicy, Runtime};
use chrono::{DateTime, Duration, TimeZone, Utc};

fn schema() -> Schema {
    let mut builder = Schema::builder();
    builder
        .dimension("user")
        .measure::<f64>("events")
        .with_any::<Count>();
    builder.build().expect("a valid schema")
}

fn day() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 3, 15, 0, 0, 0).unwrap()
}

// Each section builds its own runtime and drops it on return, which shuts it down.

/// 1. Future skew. By default a timestamp more than an hour ahead of the wall clock is refused, so
///    one broken producer cannot close every period up to the year 2090.
fn future_skew() {
    let runtime = Runtime::builder(schema()).workers(1).build().unwrap();
    let mut batch = Batch::new();
    batch.push(day(), [1.0], ["alice"]);
    batch.push(
        Utc.with_ymd_and_hms(2090, 1, 1, 0, 0, 0).unwrap(),
        [1.0],
        ["alice"],
    );
    runtime.producer().submit(batch).unwrap();
    runtime.flush().unwrap();

    let stats = runtime.stats();
    println!(
        "1. future skew: {} accepted, {} refused",
        stats.applied, stats.future_rejected
    );
}

/// 2. Dimension value limit. Every distinct user id is a new group. Cap the dimension at 100
///    values; everyone beyond that is folded into one "__other__" group, so their events still
///    count.
fn value_limit() {
    let runtime = Runtime::builder(schema())
        .workers(2)
        .max_dimension_values(100)
        .cardinality_policy(CardinalityPolicy::overflow())
        .build()
        .unwrap();
    let mut batch = Batch::new();
    for user in 0..5_000 {
        batch.push(
            day() + Duration::seconds(user % 3_600),
            [1.0],
            [format!("user-{user}")],
        );
    }
    runtime.producer().submit(batch).unwrap();
    runtime.flush().unwrap();

    let groups = runtime
        .snapshot()
        .query_range_by_value(
            BucketLevel::Day,
            day(),
            day() + Duration::days(1),
            MeasureId(0),
            DimensionMask::new().with(DimensionId(0)),
        )
        .unwrap();
    println!(
        "2. value limit: {} groups kept for 5000 users, {} events folded into \"__other__\"",
        groups.len(),
        runtime.stats().cardinality_overflowed
    );
}

/// 3. Group budget. Two hours of per-minute data against a budget of 100 groups. Going over makes
///    the runtime move to a tighter retention tier: seconds older than five minutes and minutes
///    older than half an hour are dropped, while the hour and day totals stay intact.
fn group_budget() {
    let tier = Retention::new()
        .keep(BucketLevel::Second, Duration::minutes(5))
        .keep(BucketLevel::Minute, Duration::minutes(30));
    let runtime = Runtime::builder(schema())
        .workers(1)
        .max_groups(100)
        .shed_tiers([tier])
        .governor_interval(StdDuration::from_millis(20))
        .snapshot_interval(StdDuration::from_millis(20))
        .build()
        .unwrap();
    let mut batch = Batch::new();
    for minute in 0..120 {
        batch.push(day() + Duration::minutes(minute), [1.0], ["alice"]);
    }
    runtime.producer().submit(batch).unwrap();
    runtime.flush().unwrap();

    // The budget is measured on its own interval, so wait for the first shed.
    let deadline = Instant::now() + StdDuration::from_secs(5);
    while runtime.stats().sheds == 0 && Instant::now() < deadline {
        thread::sleep(StdDuration::from_millis(5));
    }
    let snapshot = runtime.snapshot();
    println!(
        "3. budget: shed {} time(s); minute buckets left: {}, hour buckets left: {}",
        runtime.stats().sheds,
        snapshot.bucket_count(BucketLevel::Minute),
        snapshot.bucket_count(BucketLevel::Hour),
    );
}

fn main() {
    future_skew();
    value_limit();
    group_budget();
}
