//! Round-robin against key-sharded routing, and what each does to the load on the workers.
//!
//! * `RoundRobin` queues whole batches in turn: even load whatever the data looks like, but every
//!   worker may end up holding a piece of every series.
//! * `KeySharded` sends each series to one worker: the workers' state is disjoint, but one very
//!   busy series cannot be spread out.
//!
//! The per-worker counts below come from `Runtime::worker_stats`.
//!
//! Run with `cargo run --example key_sharded`.

use accreta::aggregate_set::Schema;
use accreta::aggregates::Count;
use accretart::{Batch, KeySharded, Partitioner, Runtime};
use chrono::{Duration, TimeZone, Utc};

const WORKERS: usize = 4;
const HOSTS: usize = 200;

fn schema() -> Schema {
    let mut builder = Schema::builder();
    builder
        .dimension("host")
        .measure::<f64>("requests")
        .with_any::<Count>();
    builder.build().expect("a valid schema")
}

/// Feed 10,000 samples in batches of 100. `hot_share` of them belong to one host.
fn run(label: &str, partitioner: impl Partitioner, hot_share: f64) {
    let runtime = Runtime::builder(schema())
        .workers(WORKERS)
        .partitioner(partitioner)
        .build()
        .expect("the runtime starts");
    let producer = runtime.producer();
    let start = Utc.with_ymd_and_hms(2026, 3, 15, 10, 0, 0).unwrap();

    let hot_every = if hot_share > 0.0 {
        (1.0 / (1.0 - hot_share)).round() as usize
    } else {
        0
    };
    for chunk in 0..100 {
        let mut batch = Batch::with_capacity(100);
        for i in 0..100 {
            let n = chunk * 100 + i;
            // With a hot share of 90 %, every tenth sample is spread out and the rest hit one host.
            let host = if hot_every > 0 && n % hot_every != 0 {
                "hot-host".to_string()
            } else {
                format!("host-{}", n % HOSTS)
            };
            batch.push(start + Duration::seconds((n % 3_600) as i64), [1.0], [host]);
        }
        producer.submit(batch).expect("accepted");
    }
    runtime.flush().expect("the pipeline is healthy");

    let per_worker: Vec<u64> = runtime.worker_stats().iter().map(|w| w.applied).collect();
    let total: u64 = per_worker.iter().sum();
    let busiest = *per_worker.iter().max().unwrap();
    println!(
        "{label:<28} {per_worker:?}  busiest worker: {:>3.0} % of the load",
        100.0 * busiest as f64 / total as f64
    );
}

fn main() {
    println!("samples handled by each of {WORKERS} workers\n");
    run(
        "even load, round-robin",
        accretart::RoundRobin::default(),
        0.0,
    );
    run("even load, key-sharded", KeySharded::new(), 0.0);
    println!();
    run(
        "90 % one host, round-robin",
        accretart::RoundRobin::default(),
        0.9,
    );
    run("90 % one host, key-sharded", KeySharded::new(), 0.9);
    println!(
        "\nKey sharding keeps each series on one worker, so a hot series loads one worker.\n\
         Round-robin evens that out, at the price of every worker holding part of every series."
    );
}
