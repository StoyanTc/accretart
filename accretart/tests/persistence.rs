use std::collections::BTreeMap;
use std::fs;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread;
use std::time::{Duration as StdDuration, Instant};

use accreta::aggregate_set::Schema;
use accreta::aggregates::{Count, Sum};
use accreta::measures::MeasureId;
use accreta::{BucketLevel, DimensionId, DimensionMask, RollupSnapshot};
use accretart::{
    Batch, BuildError, CardinalityPolicy, FileLog, FlushError, KeySharded, LogWriter, MemoryLog,
    Period, Persistence, PersistenceError, ReplayReport, Runtime, RuntimeBuilder, RuntimeStats,
    SyncPolicy,
};
use chrono::{DateTime, Duration, TimeZone, Utc};

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "accretart-test-{name}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn schema() -> Schema {
    let mut builder = Schema::builder();
    builder
        .dimension("host")
        .measure("value")
        .with::<Sum<f64>>()
        .with_any::<Count>();
    builder.build().unwrap()
}

/// The same shape with one more measure, so its descriptor differs.
fn other_schema() -> Schema {
    let mut builder = Schema::builder();
    builder
        .dimension("host")
        .measure("value")
        .with::<Sum<f64>>()
        .with_any::<Count>();
    builder.measure("extra").with::<Sum<f64>>();
    builder.build().unwrap()
}

fn t(h: u32, m: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 3, 15, h, m, 0).unwrap()
}

fn builder(dir: &Path) -> RuntimeBuilder {
    Runtime::builder(schema())
        .seal_interval(StdDuration::from_millis(10))
        .snapshot_interval(StdDuration::from_millis(10))
        .persistence(FileLog::new(dir).unwrap())
}

/// One sample per second for each index in `range`, value 1.0, spread over five hosts.
fn data(range: Range<i64>) -> Batch {
    let mut batch = Batch::new();
    for i in range {
        batch.push(
            t(10, 0) + Duration::seconds(i),
            [1.0],
            [format!("host-{}", i % 5)],
        );
    }
    batch
}

fn expected(range: Range<i64>) -> BTreeMap<String, (f64, u64)> {
    let mut out: BTreeMap<String, (f64, u64)> = BTreeMap::new();
    for i in range {
        let e = out.entry(format!("host-{}", i % 5)).or_default();
        e.0 += 1.0;
        e.1 += 1;
    }
    out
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

fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + StdDuration::from_secs(5);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(StdDuration::from_millis(2));
    }
}

fn build_error(result: Result<Runtime, BuildError>) -> BuildError {
    match result {
        Ok(_) => panic!("expected the build to fail"),
        Err(e) => e,
    }
}

fn segment_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "log"))
        .collect();
    files.sort();
    files
}

fn records_on_disk(dir: &Path) -> u64 {
    let report = FileLog::new(dir)
        .unwrap()
        .replay(&schema(), &mut |_| Ok(()))
        .unwrap();
    report.records
}

#[test]
fn a_restart_brings_back_everything_that_was_flushed() {
    let dir = TempDir::new("restart");
    {
        let runtime = builder(&dir.0).workers(3).build().unwrap();
        let producer = runtime.producer();
        for chunk in 0..10 {
            producer
                .submit(data(chunk * 100..chunk * 100 + 100))
                .unwrap();
        }
        runtime.flush().unwrap();
        let stats = runtime.stats();
        assert_eq!(stats.persisted_samples, 1000);
        assert_eq!(stats.persistence_errors, 0);
    }

    // The state is there as soon as `build` returns, with no flush and no waiting.
    let runtime = builder(&dir.0).workers(3).build().unwrap();
    assert_eq!(totals(&runtime.snapshot()), expected(0..1000));
    let stats = runtime.stats();
    assert_eq!(stats.recovered_samples, 1000);
    assert_eq!(stats.recovered_torn_tails, 0);
    assert_eq!(
        accounted(&stats),
        stats.submitted_samples + stats.recovered_samples
    );
}

#[test]
fn restarting_repeatedly_does_not_duplicate_data() {
    let dir = TempDir::new("repeat");
    {
        let runtime = builder(&dir.0).workers(2).build().unwrap();
        runtime.producer().submit(data(0..300)).unwrap();
        runtime.flush().unwrap();
    }
    {
        let runtime = builder(&dir.0).workers(2).build().unwrap();
        assert_eq!(runtime.stats().recovered_samples, 300);
        runtime.producer().submit(data(300..500)).unwrap();
        runtime.flush().unwrap();
    }
    // Two earlier runs: the second one's log holds only what it ingested itself (200), not what it
    // replayed, so nothing is counted twice.
    let runtime = builder(&dir.0).workers(2).build().unwrap();
    assert_eq!(runtime.stats().recovered_samples, 500);
    assert_eq!(totals(&runtime.snapshot()), expected(0..500));
}

#[test]
fn the_worker_count_and_routing_may_change_between_runs() {
    let dir = TempDir::new("reshape");
    {
        let runtime = builder(&dir.0).workers(4).build().unwrap();
        let producer = runtime.producer();
        for chunk in 0..8 {
            producer.submit(data(chunk * 50..chunk * 50 + 50)).unwrap();
        }
        runtime.flush().unwrap();
    }
    let runtime = builder(&dir.0)
        .workers(2)
        .partitioner(KeySharded::new())
        .build()
        .unwrap();
    assert_eq!(totals(&runtime.snapshot()), expected(0..400));
}

#[test]
fn an_abandoned_runtime_loses_at_most_what_was_not_flushed() {
    let dir = TempDir::new("abandon");
    let runtime = builder(&dir.0).workers(2).build().unwrap();
    let producer = runtime.producer();
    producer.submit(data(0..200)).unwrap();
    runtime.flush().unwrap();
    producer.submit(data(200..400)).unwrap();
    // A crash: no shutdown, no drop, so nothing buffered is written out.
    std::mem::forget(runtime);

    let restarted = builder(&dir.0).workers(2).build().unwrap();
    let recovered = restarted.stats().recovered_samples;
    // The flushed batch is certain; the later one is all or nothing, never half.
    assert!(
        recovered == 200 || recovered == 400,
        "recovered {recovered}"
    );
    assert_eq!(totals(&restarted.snapshot()), expected(0..recovered as i64));
}

#[test]
fn a_torn_final_write_is_survived() {
    let dir = TempDir::new("torn");
    {
        let runtime = builder(&dir.0).workers(1).build().unwrap();
        let producer = runtime.producer();
        for chunk in 0..5 {
            producer
                .submit(data(chunk * 100..chunk * 100 + 100))
                .unwrap();
        }
        runtime.flush().unwrap();
    }
    let files = segment_files(&dir.0);
    assert_eq!(files.len(), 1);
    let len = fs::metadata(&files[0]).unwrap().len();
    fs::OpenOptions::new()
        .write(true)
        .open(&files[0])
        .unwrap()
        .set_len(len - 3)
        .unwrap();

    let runtime = builder(&dir.0).workers(1).build().unwrap();
    let stats = runtime.stats();
    assert_eq!(stats.recovered_torn_tails, 1);
    assert_eq!(stats.recovered_batches, 4);
    assert_eq!(totals(&runtime.snapshot()), expected(0..400));
}

#[test]
fn damage_in_the_middle_of_the_log_refuses_to_start() {
    let dir = TempDir::new("corrupt");
    {
        let runtime = Runtime::builder(schema())
            .workers(1)
            .persistence(FileLog::new(&dir.0).unwrap().segment_bytes(300))
            .build()
            .unwrap();
        let producer = runtime.producer();
        for chunk in 0..6 {
            producer.submit(data(chunk * 20..chunk * 20 + 20)).unwrap();
        }
        runtime.flush().unwrap();
    }
    let files = segment_files(&dir.0);
    assert!(files.len() > 1, "expected several segments");
    let mut bytes = fs::read(&files[0]).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    fs::write(&files[0], bytes).unwrap();

    let error = build_error(builder(&dir.0).workers(1).build());
    assert!(
        matches!(error, BuildError::Recovery(PersistenceError::Corrupt(_))),
        "{error:?}"
    );
}

#[test]
fn a_log_for_another_schema_refuses_to_start() {
    let dir = TempDir::new("schema");
    {
        let runtime = builder(&dir.0).workers(1).build().unwrap();
        runtime.producer().submit(data(0..10)).unwrap();
        runtime.flush().unwrap();
    }
    let result = Runtime::builder(other_schema())
        .persistence(FileLog::new(&dir.0).unwrap())
        .build();
    assert!(matches!(
        build_error(result),
        BuildError::Recovery(PersistenceError::SchemaMismatch)
    ));
}

#[test]
fn periods_that_closed_before_the_restart_are_announced_again() {
    let dir = TempDir::new("announce");
    let configure = |b: RuntimeBuilder| {
        b.workers(1)
            .close_levels([BucketLevel::Minute])
            .allowed_lateness(StdDuration::from_secs(5))
    };
    {
        let runtime = configure(builder(&dir.0)).build().unwrap();
        let mut batch = Batch::new();
        batch.push(t(10, 0) + Duration::seconds(10), [4.0], ["a"]);
        batch.push(t(10, 1) + Duration::seconds(30), [1.0], ["a"]);
        runtime.producer().submit(batch).unwrap();
        runtime.flush().unwrap();
    }

    let (b, updates) = configure(builder(&dir.0)).with_subscription();
    let runtime = b.build().unwrap();
    let update = updates
        .try_recv()
        .expect("recovery announces what it closed");
    assert_eq!(
        update.closed,
        vec![Period {
            level: BucketLevel::Minute,
            start: t(10, 0)
        }]
    );
    assert!(update.revised.is_empty());
    assert_eq!(runtime.watermark(), update.watermark);
    assert!(
        updates.try_recv().is_err(),
        "announced once, not once per tick"
    );

    // A subscription made after the build starts from now: recovery is not replayed to it.
    let late = runtime.subscribe();
    assert!(late.try_recv().is_err());
}

#[test]
fn flush_is_the_durability_point() {
    let dir = TempDir::new("durable");
    let runtime = builder(&dir.0).workers(2).build().unwrap();
    runtime.producer().submit(data(0..100)).unwrap();
    runtime.flush().unwrap();
    // Read the log back from disk while the runtime is still running.
    assert!(records_on_disk(&dir.0) >= 1);
}

#[test]
fn every_record_policy_does_not_wait_for_a_flush() {
    let dir = TempDir::new("every");
    let runtime = Runtime::builder(schema())
        .workers(1)
        .seal_interval(StdDuration::from_secs(10))
        .persistence(
            FileLog::new(&dir.0)
                .unwrap()
                .sync_policy(SyncPolicy::EveryRecord),
        )
        .build()
        .unwrap();
    runtime.producer().submit(data(0..10)).unwrap();
    wait_until("the record to be written", || {
        runtime.stats().persisted_records == 1
    });
    assert_eq!(records_on_disk(&dir.0), 1);
}

#[test]
fn admitted_data_is_what_gets_logged() {
    let dir = TempDir::new("admission");
    let configure = |b: RuntimeBuilder| {
        b.workers(2)
            .max_dimension_values(2)
            .cardinality_policy(CardinalityPolicy::overflow())
    };
    let (before, persisted) = {
        let runtime = configure(builder(&dir.0)).build().unwrap();
        let mut batch = data(0..100);
        // Dated far ahead of the wall clock: refused, so never logged.
        batch.push(
            Utc.with_ymd_and_hms(2090, 1, 1, 0, 0, 0).unwrap(),
            [1.0],
            ["host-0"],
        );
        runtime.producer().submit(batch).unwrap();
        runtime.flush().unwrap();
        let stats = runtime.stats();
        assert_eq!(stats.future_rejected, 1);
        assert_eq!(stats.persisted_samples, 100);
        (totals(&runtime.snapshot()), stats.persisted_samples)
    };
    assert!(before.contains_key("__other__"));

    let runtime = configure(builder(&dir.0)).build().unwrap();
    assert_eq!(totals(&runtime.snapshot()), before);
    let stats = runtime.stats();
    assert_eq!(stats.recovered_samples, persisted);
    // Replay does not apply the future-skew check again.
    assert_eq!(stats.future_rejected, 0);
}

struct Failing;
struct FailingWriter;

impl Persistence for Failing {
    fn open_writer(&self, _: usize, _: &Schema) -> Result<Box<dyn LogWriter>, PersistenceError> {
        Ok(Box::new(FailingWriter))
    }

    fn replay(
        &self,
        _: &Schema,
        _: &mut dyn FnMut(&[u8]) -> Result<(), PersistenceError>,
    ) -> Result<ReplayReport, PersistenceError> {
        Ok(ReplayReport::default())
    }
}

impl LogWriter for FailingWriter {
    fn append(&mut self, _: &[u8]) -> Result<(), PersistenceError> {
        Err(PersistenceError::Other("disk full".into()))
    }

    fn sync(&mut self) -> Result<(), PersistenceError> {
        Ok(())
    }
}

#[test]
fn a_failing_log_is_reported_by_flush_while_the_data_keeps_flowing() {
    let runtime = Runtime::builder(schema())
        .workers(2)
        .persistence(Failing)
        .build()
        .unwrap();
    runtime.producer().submit(data(0..50)).unwrap();

    match runtime.flush() {
        Err(FlushError::Persistence(message)) => {
            assert!(message.contains("disk full"), "{message}")
        }
        other => panic!("expected a persistence error, got {other:?}"),
    }
    assert!(runtime.stats().persistence_errors >= 1);
    // The data is still ingested and visible.
    assert_eq!(totals(&runtime.snapshot()), expected(0..50));
    // The failure is reported once; with nothing new to log the next flush is clean.
    assert!(runtime.flush().is_ok());
}

struct OpenFails;

impl Persistence for OpenFails {
    fn open_writer(&self, _: usize, _: &Schema) -> Result<Box<dyn LogWriter>, PersistenceError> {
        Err(PersistenceError::Other("read-only file system".into()))
    }

    fn replay(
        &self,
        _: &Schema,
        _: &mut dyn FnMut(&[u8]) -> Result<(), PersistenceError>,
    ) -> Result<ReplayReport, PersistenceError> {
        Ok(ReplayReport::default())
    }
}

#[test]
fn a_log_that_cannot_be_opened_is_a_build_error() {
    let result = Runtime::builder(schema()).persistence(OpenFails).build();
    assert!(matches!(build_error(result), BuildError::Persistence(_)));
}

#[test]
fn the_memory_log_is_a_complete_backend() {
    let log = MemoryLog::new();
    {
        let runtime = Runtime::builder(schema())
            .workers(2)
            .persistence(log.clone())
            .build()
            .unwrap();
        runtime.producer().submit(data(0..120)).unwrap();
        runtime.flush().unwrap();
    }
    assert!(!log.is_empty());
    let runtime = Runtime::builder(schema()).persistence(log).build().unwrap();
    assert_eq!(totals(&runtime.snapshot()), expected(0..120));
}
