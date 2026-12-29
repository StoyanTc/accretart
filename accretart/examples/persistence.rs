//! Surviving a restart: the runtime logs what its workers ingest and replays it on the next start.
//!
//! The first runtime writes some data and flushes, which is the durability point, and then goes
//! away as a process would on exit or crash. The second one opens the same directory and has the
//! data back before `build` returns. Periods that had closed are announced again through a
//! subscription made *before* the build, because recovery happens inside it.
//!
//! Run with `cargo run --example persistence`.

use std::fs;
use std::path::Path;
use std::time::Duration as StdDuration;

use accreta::aggregate_set::Schema;
use accreta::aggregates::{Count, Sum};
use accreta::measures::MeasureId;
use accreta::{BucketLevel, DimensionId, DimensionMask, RollupSnapshot};
use accretart::{Batch, FileLog, Runtime, RuntimeBuilder, SyncPolicy};
use chrono::{DateTime, Duration, TimeZone, Utc};

fn schema() -> Schema {
    let mut builder = Schema::builder();
    builder
        .dimension("host")
        .measure("value")
        .with::<Sum<f64>>()
        .with_any::<Count>();
    builder.build().expect("a valid schema")
}

/// The same configuration for every start of the program, as a real service would have.
fn runtime_in(dir: &Path) -> RuntimeBuilder {
    let log = FileLog::new(dir)
        .expect("the directory is usable")
        // Also sync once a second, so a crash loses at most about a second of data.
        .sync_policy(SyncPolicy::Interval(StdDuration::from_secs(1)));
    // One worker keeps the watermark simple here; with several, the slowest one decides.
    Runtime::builder(schema())
        .workers(1)
        .close_levels([BucketLevel::Minute])
        .allowed_lateness(StdDuration::from_secs(5))
        .persistence(log)
}

fn samples(start: DateTime<Utc>, seconds: std::ops::Range<i64>) -> Batch {
    let mut batch = Batch::new();
    for s in seconds {
        batch.push(
            start + Duration::seconds(s),
            [1.0],
            [format!("web-{}", s % 3)],
        );
    }
    batch
}

fn total(snapshot: &RollupSnapshot, day: DateTime<Utc>) -> u64 {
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
    let dir = std::env::temp_dir().join(format!("accretart-example-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let start = Utc.with_ymd_and_hms(2026, 3, 15, 10, 0, 0).unwrap();
    let day = BucketLevel::Day.truncate(start);

    // First run -------------------------------------------------------------------------------
    {
        let runtime = runtime_in(&dir).build().expect("the runtime starts");
        runtime
            .producer()
            .submit(samples(start, 0..180))
            .expect("accepted");
        // Not durable yet: the workers append in the background. `flush` makes it durable.
        runtime.flush().expect("the data is on disk");
        let stats = runtime.stats();
        println!(
            "run 1: logged {} observations ({} record(s))",
            stats.persisted_samples, stats.persisted_records
        );
    } // the runtime goes away, as a process would

    let mut files: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap())
        .map(|e| {
            (
                e.file_name().to_string_lossy().into_owned(),
                e.metadata().unwrap().len(),
            )
        })
        .collect();
    files.sort();
    for (name, bytes) in &files {
        println!("       {name}  {bytes} bytes");
    }

    // Second run ------------------------------------------------------------------------------
    // Subscribe before building: recovery happens inside `build`.
    let (builder, updates) = runtime_in(&dir).with_subscription();
    let runtime = builder.build().expect("the log is replayed");
    let stats = runtime.stats();
    println!(
        "run 2: recovered {} observations from {} record(s) before build() returned",
        stats.recovered_samples, stats.recovered_batches
    );
    println!(
        "       visible right away: {}",
        total(&runtime.snapshot(), day)
    );
    if let Ok(update) = updates.try_recv() {
        for period in update.closed {
            println!(
                "       minute {} had closed: announced again",
                period.start.format("%H:%M")
            );
        }
    }

    // Carry on where the first run stopped. The replayed data is not logged a second time.
    runtime
        .producer()
        .submit(samples(start, 180..240))
        .expect("accepted");
    runtime.flush().expect("the data is on disk");
    println!(
        "       after 60 more seconds: {}",
        total(&runtime.snapshot(), day)
    );
    println!(
        "       this run logged {} observations (not the {} it replayed)",
        runtime.stats().persisted_samples,
        runtime.stats().recovered_samples
    );

    drop(runtime);
    let _ = fs::remove_dir_all(&dir);
}
