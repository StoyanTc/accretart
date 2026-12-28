use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration as StdDuration, Instant};

use accreta::aggregate_set::Schema;
use accreta::aggregates::{Count, Sum};
use accreta::measures::MeasureId;
use accreta::{BucketLevel, DimensionId, DimensionMask, RollupSnapshot};
use accretart::{
    Batch, CloseReason, ManualClock, Partitioner, Period, PeriodUpdate, Runtime, RuntimeBuilder,
    Subscription,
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

/// 2026-03-15 at `h:m:00` UTC.
fn t(h: u32, m: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 3, 15, h, m, 0).unwrap()
}

fn secs(n: i64) -> Duration {
    Duration::seconds(n)
}

fn minute(h: u32, m: u32) -> Period {
    Period {
        level: BucketLevel::Minute,
        start: t(h, m),
    }
}

fn builder() -> RuntimeBuilder {
    Runtime::builder(schema())
        .seal_interval(StdDuration::from_millis(10))
        .snapshot_interval(StdDuration::from_millis(10))
}

fn batch_of(samples: &[(DateTime<Utc>, f64)]) -> Batch {
    let mut b = Batch::new();
    for &(ts, v) in samples {
        b.push(ts, [v], ["a"]);
    }
    b
}

fn recv(sub: &Subscription) -> PeriodUpdate {
    sub.recv_timeout(StdDuration::from_secs(5))
        .expect("no update within 5 seconds")
}

fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + StdDuration::from_secs(5);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(StdDuration::from_millis(2));
    }
}

/// (sum, count) of the minute starting at `start`.
fn minute_total(snapshot: &RollupSnapshot, start: DateTime<Utc>) -> (f64, u64) {
    let totals = snapshot
        .query_range_by_value(
            BucketLevel::Minute,
            start,
            start + Duration::minutes(1),
            MeasureId(0),
            DimensionMask::new().with(DimensionId(0)),
        )
        .unwrap();
    let set = &totals[&vec!["a".to_string()]];
    (
        set.get::<Sum<f64>>().unwrap().value(),
        set.get::<Count>().unwrap().value(),
    )
}

/// Sends batches to the workers named in `script`, in order.
struct Script(Mutex<VecDeque<usize>>);

impl Script {
    fn new(order: &[usize]) -> Self {
        Self(Mutex::new(order.iter().copied().collect()))
    }
}

impl Partitioner for Script {
    fn select(&self, _workers: usize) -> usize {
        self.0.lock().unwrap().pop_front().unwrap_or(0)
    }
}

#[test]
fn a_minute_closes_when_the_watermark_passes_its_end() {
    let runtime = builder()
        .workers(1)
        .close_levels([BucketLevel::Minute])
        .allowed_lateness(StdDuration::from_secs(5))
        .build()
        .unwrap();
    let updates = runtime.subscribe();

    // Newest event time 10:01:30, so the watermark is 10:01:25: minute 10:00 is complete,
    // minute 10:01 is not.
    runtime
        .producer()
        .submit(batch_of(&[
            (t(10, 0) + secs(10), 4.0),
            (t(10, 0) + secs(50), 6.0),
            (t(10, 1) + secs(30), 1.0),
        ]))
        .unwrap();

    let update = recv(&updates);
    assert_eq!(update.reason, CloseReason::Watermark);
    assert_eq!(update.closed, vec![minute(10, 0)]);
    assert!(update.revised.is_empty());
    assert_eq!(update.watermark, Some(t(10, 1) + secs(25)));
    assert_eq!(runtime.watermark(), Some(t(10, 1) + secs(25)));
    // The snapshot that comes with the update already holds the closed minute's data.
    assert_eq!(minute_total(&update.snapshot, t(10, 0)), (10.0, 2));

    let _ = runtime.shutdown();
}

#[test]
fn late_data_for_a_closed_period_is_folded_in_and_reported_as_revised() {
    let runtime = builder()
        .workers(1)
        .close_levels([BucketLevel::Minute])
        .allowed_lateness(StdDuration::from_secs(5))
        .build()
        .unwrap();
    let updates = runtime.subscribe();
    let producer = runtime.producer();

    producer
        .submit(batch_of(&[
            (t(10, 0) + secs(10), 10.0),
            (t(10, 1) + secs(30), 1.0),
        ]))
        .unwrap();
    assert_eq!(recv(&updates).closed, vec![minute(10, 0)]);

    // Older than the watermark (10:01:25): minute 10:00 has already been announced.
    producer
        .submit(batch_of(&[(t(10, 0) + secs(40), 100.0)]))
        .unwrap();
    let update = recv(&updates);
    assert!(update.closed.is_empty());
    assert_eq!(update.revised, vec![minute(10, 0)]);
    assert_eq!(minute_total(&update.snapshot, t(10, 0)), (110.0, 2));
    assert_eq!(runtime.stats().periods_revised, 1);

    let _ = runtime.shutdown();
}

#[test]
fn the_slowest_worker_holds_the_watermark_back() {
    let runtime = builder()
        .workers(2)
        .partitioner(Script::new(&[0, 1, 1]))
        .close_levels([BucketLevel::Minute])
        .allowed_lateness(StdDuration::ZERO)
        .idle_timeout(None)
        .build()
        .unwrap();
    let updates = runtime.subscribe();
    let producer = runtime.producer();

    producer.submit(batch_of(&[(t(10, 5), 1.0)])).unwrap(); // worker 0, far ahead
    producer
        .submit(batch_of(&[(t(10, 0) + secs(30), 2.0)]))
        .unwrap(); // worker 1, behind

    // Worker 1 is the slowest, so the watermark sits at its newest event time and the minute
    // 10:00 (which ends at 10:01:00) stays open.
    wait_until("the watermark to settle", || {
        runtime.watermark() == Some(t(10, 0) + secs(30))
    });
    assert!(updates.try_recv().is_err());

    // Worker 1 catches up past 10:03; worker 0 (10:05) is now the faster one.
    producer.submit(batch_of(&[(t(10, 3), 3.0)])).unwrap();
    let update = recv(&updates);
    assert_eq!(update.watermark, Some(t(10, 3)));
    assert_eq!(update.closed, vec![minute(10, 0)]);

    let _ = runtime.shutdown();
}

#[test]
fn an_idle_worker_stops_holding_the_watermark_back() {
    let clock = Arc::new(ManualClock::new());
    let runtime = builder()
        .workers(2)
        .partitioner(Script::new(&[0, 1, 1]))
        .close_levels([BucketLevel::Minute])
        .allowed_lateness(StdDuration::ZERO)
        .idle_timeout(Some(StdDuration::from_secs(5)))
        .clock(clock.clone())
        .build()
        .unwrap();
    let updates = runtime.subscribe();
    let producer = runtime.producer();

    producer
        .submit(batch_of(&[(t(10, 0) + secs(30), 1.0)]))
        .unwrap(); // worker 0
    producer.submit(batch_of(&[(t(10, 10), 2.0)])).unwrap(); // worker 1
    wait_until("the watermark to settle", || {
        runtime.watermark() == Some(t(10, 0) + secs(30))
    });
    assert!(updates.try_recv().is_err());

    // Worker 0 falls silent. Once the clock passes the idle timeout, worker 1 alone decides,
    // as soon as it reports again.
    clock.advance(StdDuration::from_secs(6));
    producer
        .submit(batch_of(&[(t(10, 10) + secs(5), 3.0)]))
        .unwrap();

    let update = recv(&updates);
    assert_eq!(update.watermark, Some(t(10, 10) + secs(5)));
    assert_eq!(update.closed, vec![minute(10, 0)]);

    let _ = runtime.shutdown();
}

fn collect_updates(updates: Subscription) -> Vec<PeriodUpdate> {
    updates.into_iter().collect()
}

fn closed_by(updates: &[PeriodUpdate], reason: CloseReason) -> BTreeSet<Period> {
    updates
        .iter()
        .filter(|u| u.reason == reason)
        .flat_map(|u| u.closed.iter().copied())
        .collect()
}

#[test]
fn shutdown_closes_every_period_still_open() {
    let runtime = builder()
        .workers(1)
        .close_levels([BucketLevel::Minute, BucketLevel::Hour])
        .allowed_lateness(StdDuration::ZERO)
        .build()
        .unwrap();
    let updates = runtime.subscribe();

    // Newest event time 11:30, so the watermark closes minute 10:00 and hour 10:00 on its own;
    // minute 11:30 and hour 11:00 are still open when the input ends.
    runtime
        .producer()
        .submit(batch_of(&[(t(10, 0) + secs(10), 1.0), (t(11, 30), 2.0)]))
        .unwrap();
    let _ = runtime.shutdown();
    let updates = collect_updates(updates);

    let hour = |h| Period {
        level: BucketLevel::Hour,
        start: t(h, 0),
    };
    assert_eq!(
        closed_by(&updates, CloseReason::Watermark),
        BTreeSet::from([minute(10, 0), hour(10)])
    );
    assert_eq!(
        closed_by(&updates, CloseReason::EndOfInput),
        BTreeSet::from([minute(11, 30), hour(11)])
    );
    assert_eq!(updates.last().unwrap().reason, CloseReason::EndOfInput);
}

#[test]
fn shutdown_can_leave_open_periods_open() {
    let runtime = builder()
        .workers(1)
        .close_levels([BucketLevel::Minute])
        .allowed_lateness(StdDuration::ZERO)
        .close_on_shutdown(false)
        .build()
        .unwrap();
    let updates = runtime.subscribe();
    runtime
        .producer()
        .submit(batch_of(&[
            (t(10, 0) + secs(10), 1.0),
            (t(10, 1) + secs(10), 2.0),
        ]))
        .unwrap();
    let _ = runtime.shutdown();
    let updates = collect_updates(updates);

    assert!(closed_by(&updates, CloseReason::EndOfInput).is_empty());
    assert_eq!(
        closed_by(&updates, CloseReason::Watermark),
        BTreeSet::from([minute(10, 0)])
    );
}

#[test]
fn closing_can_be_turned_off() {
    let runtime = builder().workers(1).close_levels([]).build().unwrap();
    let updates = runtime.subscribe();
    runtime
        .producer()
        .submit(batch_of(&[(t(10, 0), 1.0), (t(11, 0), 2.0)]))
        .unwrap();
    let finished = runtime.shutdown();
    assert!(collect_updates(updates).is_empty());
    assert_eq!(finished.stats.periods_closed, 0);
}

#[test]
fn a_far_future_timestamp_does_not_stall_the_folder() {
    // With the skew check off, one bogus timestamp decades ahead moves the watermark with it.
    // The folder must still answer promptly instead of probing every minute in between.
    let runtime = builder()
        .workers(1)
        .close_levels([BucketLevel::Minute])
        .allowed_lateness(StdDuration::ZERO)
        .max_future_skew(None)
        .build()
        .unwrap();
    let updates = runtime.subscribe();
    let future = Utc.with_ymd_and_hms(2090, 1, 1, 0, 0, 0).unwrap();
    runtime
        .producer()
        .submit(batch_of(&[(t(10, 0), 1.0), (future, 2.0)]))
        .unwrap();
    let started = Instant::now();
    let update = recv(&updates);
    assert!(started.elapsed() < StdDuration::from_secs(2));
    assert_eq!(update.closed, vec![minute(10, 0)]);
    let _ = runtime.shutdown();
}
