# accretart

[![CI](https://github.com/StoyanTc/accretart/actions/workflows/ci.yml/badge.svg)](https://github.com/StoyanTc/accretart/actions/workflows/ci.yml)

Runtime for [accreta](https://crates.io/crates/accreta): concurrent ingestion, worker-local
aggregation, watermarks, period close and lock-free snapshot publishing.

This repository is a workspace. The crate you embed is [`accretart`](accretart/); further crates
(an API server, for one) will live next to it.

| Crate | Purpose |
|---|---|
| [`accretart`](accretart/) | The embeddable runtime. |

```text
producers --> bounded queues --> workers (one Engine each) --seal--> folder --> snapshots
                   ^                                                   |  \
                   +------------- backpressure / overload policy ------+   +--> watermark
                                                                              --> closed / revised periods
```

## Usage

```rust
use accreta::aggregate_set::Schema;
use accreta::aggregates::{Count, Sum};
use accreta::BucketLevel;
use accretart::{Batch, KeySharded, Runtime};
use std::time::Duration;

let mut builder = Schema::builder();
builder.dimension("host").measure("value").with::<Sum<f64>>().with_any::<Count>();
let schema = builder.build()?;

let runtime = Runtime::builder(schema)
    .workers(4)
    // Close minutes and hours once the watermark, 5 s behind the newest data, passes them.
    .close_levels([BucketLevel::Minute, BucketLevel::Hour])
    .allowed_lateness(Duration::from_secs(5))
    // Keep each series on one worker (the default, RoundRobin, spreads whole batches).
    .partitioner(KeySharded::new())
    // Protect the pipeline (illustrative numbers; size them for your data).
    .max_dimension_values(10_000)
    .max_groups(5_000_000)
    .build()?;

let producer = runtime.producer();          // clone it into as many threads as you like
let timestamp = chrono::Utc::now();
let mut batch = Batch::new();
batch.push(timestamp, [12.5], ["web-1"]);
producer.submit(batch)?;

let updates = runtime.subscribe();          // closed and revised periods, with a snapshot
runtime.flush()?;                           // everything submitted so far is now visible
let latest = runtime.snapshot();            // lock-free read of the current history
let finished = runtime.shutdown();          // drains everything, returns the final snapshot
```

Runnable programs are in [`accretart/examples`](accretart/examples):

| Example | Shows |
|---|---|
| `basic` | one thread in, totals out |
| `multi_producer` | four producers, a reader polling snapshots, throughput |
| `period_close` | a minute closing, then being revised by a late sample |
| `governor` | future skew, the value limit and the group budget, each against its failure |
| `flush` | read your own writes: data is invisible until `flush`, then everything is there |
| `key_sharded` | round-robin against key-sharded routing, with an even and a skewed load |
| `persistence` | a restart that gets its data back, and re-announces the periods that had closed |
| `custom_persistence` | writing your own persistence backend (two small traits) |

```sh
cargo run --example basic
cargo run --release --example multi_producer
cargo run --release --example multi_producer -- sharded   # key-sharded routing
```

## Reading while writing

You never have to stop the runtime to read from it. Workers write into their own engines, the
folder merges their output and publishes immutable snapshots, and `runtime.snapshot()` loads the
latest one with a single atomic read: no lock, and no wait on the pipeline.

```rust
producer.submit(batch)?;
runtime.flush()?;                          // everything submitted so far is now visible
let snapshot = runtime.snapshot();         // Arc<RollupSnapshot>, safe to hold and share
let totals = snapshot.query_range_by_value(level, from, to, measure, mask)?;
```

What you get:

- **A consistent view.** A snapshot is a point in time. Every level (second to year) in it agrees
  with the others, and it never changes while you hold it, however much data arrives meanwhile.
- **Concurrent readers.** Any number of threads can read at once, including the same snapshot.
  Readers cost the writers nothing but memory (see below).

What you do not get:

- **Always-current data.** Without a flush a snapshot lags the newest submissions by up to
  `seal_interval + snapshot_interval` (100 ms + 250 ms by default) plus any time in the queues.
  `flush()` removes the lag on demand at the price of one extra seal per worker, so call it where
  the result is needed, not on every read.
- **A fixed answer over time.** If late data arrives, a later snapshot can differ from an earlier
  one for the same period; that is what `revised` updates announce. For the figures as they stood
  when a period closed, use the snapshot that came with its `PeriodUpdate`.

One thing to watch: a snapshot you hold keeps every bucket that has changed since alive. Holding
one for a few milliseconds is free; holding one for hours while data keeps arriving costs memory.
A subscriber that stops reading does the same, because every queued `PeriodUpdate` carries a
snapshot. The group budget does not count pinned snapshots, so take a fresh snapshot per query or
refresh rather than keeping one as a cache.

Shut the runtime down when the end of the input is the point (it reports the last open periods as
closed), not in order to read.

## Surviving restarts

```rust
let log = FileLog::new("data/accretart")?;                 // a directory of segment files
let (builder, updates) = Runtime::builder(schema)
    .persistence(log)
    .with_subscription();                                  // subscribe BEFORE build: see below
let runtime = builder.build()?;                            // replays earlier runs, then returns

runtime.flush()?;                                          // the durability point
```

Each worker appends every batch it admits to a log before folding it. On the next start the
runtime replays those logs through the normal pipeline, so `build` returns with the state already
restored, and one update announces every period the replayed data closed. Subscribe *before*
`build`, because recovery happens inside it.

- `submit` returning `Ok` means queued, not on disk. `flush()` is what makes data durable; check
  its result, because it reports a log that could not be written.
- accreta cannot yet serialise aggregate state, so the **input** is logged, not the state. The log
  only grows, and recovery time grows with it. `docs/persistence.md` says what that means and what
  a checkpoint would need from accreta.
- The seam is two traits (`Persistence`, `LogWriter`), so other backends plug in without touching
  the core; `custom_persistence` shows one.

See [`docs/watermarks-and-period-close.md`](docs/watermarks-and-period-close.md) for how periods
are closed, [`docs/memory-governor.md`](docs/memory-governor.md) for limits and budgets,
[`docs/flush-and-routing.md`](docs/flush-and-routing.md) for `flush` and the partitioners,
[`docs/persistence.md`](docs/persistence.md) for the log and recovery,
[`CHANGELOG.md`](CHANGELOG.md) for what exists, and
[`CONTRIBUTING.md`](CONTRIBUTING.md) before opening a PR.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
