# Changelog

All notable changes to the accretart project are documented here.

## [Unreleased]

First release will be 0.1.0.

### Core (`accretart`)

#### Added

- **Runtime.** `Runtime::builder(schema)` starts worker threads, each owning an accreta `Engine`,
  and one folder thread. `Producer` is a cloneable, thread-safe submit handle; `Batch` and
  `Observation` are owned data that can cross threads.
- **Partitioning.** The `Partitioner` trait chooses a worker per batch; `RoundRobin` is the
  default. Workers' state is merged by dimension value, so any worker may see any series.
- **Backpressure.** Bounded per-worker queues and a bounded worker-to-folder queue.
  `OverloadPolicy::Block`, `Reject` (the batch is handed back in `SubmitError::Full`) and
  `DropNewest` (counted in `RuntimeStats::dropped_samples`).
- **Merging and snapshots.** Workers `seal()` on a timer; the folder applies every sealed batch
  with `RollupEngine::merging` and publishes immutable `RollupSnapshot`s. `Runtime::snapshot`
  returns the latest without blocking the pipeline.
- **Watermarks.** The watermark is the newest event time of the slowest active worker minus
  `allowed_lateness`, and never moves backwards. A worker quiet for longer than `idle_timeout` is
  left out; a worker that has not reported yet holds the watermark back until it reports or times
  out. `Runtime::watermark` reads it.
- **Period close.** A period closes when the watermark passes its end. `Runtime::subscribe`
  delivers `PeriodUpdate`s listing `closed` and `revised` periods, with a snapshot that holds
  their data. `RuntimeBuilder::close_levels` chooses the levels (default `Minute` and above).
  Late data for a closed period is folded in and reported as `revised`.
- **End of input.** `close_on_shutdown` (default on) closes every period still open when the
  runtime shuts down, reported with `CloseReason::EndOfInput`.
- **Clock.** The `Clock` trait, `SystemClock` and `ManualClock` drive idle detection, so idle
  handling can be tested without sleeping.
- **Future-skew limit.** `max_future_skew` (default one hour) discards observations dated too far
  ahead of the wall clock, before they can move the watermark. Counted in
  `RuntimeStats::future_rejected`. `Clock` gained `utc_now`, and `ManualClock::starting_at` fixes
  the wall-clock reading for tests.
- **Cardinality guard.** `max_dimension_values`, `max_values_for` and `cardinality_policy` limit
  the number of distinct values per dimension, shared by all workers. Values beyond the limit are
  rejected or folded into an overflow group (`CardinalityPolicy`).
- **Memory governor.** `max_groups` budgets the group entries of the published history.
  Exceeding it moves through the retention `shed_tiers`, which drop detail while the coarser
  levels keep the totals, and then freezes admission of new dimension values. It steps back down
  once usage is under 80 % of the budget. New `RuntimeStats`: `groups`, `shed_tier`, `sheds`,
  `under_pressure`.
- **`flush`.** `Runtime::flush` (and `flush_timeout`) waits until everything submitted so far is
  ingested, folded and published, and the period updates it triggers have been delivered. A
  barrier travels through every worker queue and the worker-to-folder channel. It is not a
  shutdown. Errors: `FlushError::{PipelineDown, Timeout}`.
- **Key-sharded routing.** `Partitioner` gained `Granularity` and a sample-level `shard` method;
  `KeySharded` (all dimensions, or `by_dimensions`) keeps each series on one worker. Producers
  split batches per worker, so a submit can be accepted in part: under `Reject`,
  `SubmitError::Full` carries back only the refused observations.
- **Per-worker counters.** `Runtime::worker_stats` returns a `WorkerStats` per worker, to see how
  evenly a partitioner spreads the load. `Observation` gained `dimensions()` and `measures()` for
  custom partitioners.
- **Persistence seam.** `Persistence` (opens a `LogWriter` per worker and replays earlier runs)
  and `LogWriter` (one worker's append-only log), both over opaque byte records in a versioned
  format that accretart owns. Workers log what they *admit*, before folding it; `build` replays
  earlier runs through the normal pipeline, so the state is back when it returns. Replayed
  batches are not logged again, so restarts do not duplicate data. `Runtime::flush` is the
  durability point and returns `FlushError::Persistence` if a log failed. Counters:
  `persisted_records`, `persisted_samples`, `persistence_errors`, `recovered_batches`,
  `recovered_samples`, `recovered_torn_tails`.
- **`FileLog`.** Segment files with a CRC on every record, a schema check in each header, new
  files for every run, and tolerance for a torn final write. `SyncPolicy::{OnFlush, Interval,
  EveryRecord}`. `MemoryLog` is the in-memory reference backend.
- **`RuntimeBuilder::with_subscription`** subscribes before the build, so periods closed during
  recovery are announced (once, when recovery ends).
- **Continuous integration.** GitHub Actions: tests on Linux and Windows, an MSRV (1.89) check,
  clippy and rustfmt, and rustdoc with warnings denied. Dependabot for Cargo and Actions.
- **Examples.** `basic`, `multi_producer`, `period_close`, `governor`, `flush` and `key_sharded`
  under `accretart/examples/`.
- `RuntimeStats` counters and a graceful `Runtime::shutdown` that drains every queue and returns
  the final snapshot in `Shutdown`.
- Tests: concurrent producers against a brute-force expectation, late data reaching coarse
  levels, overload accounting, shutdown behavior, malformed samples, and the watermark and
  period-close scenarios (slowest worker, idle worker, late revision, end of input, a far-future
  timestamp).

#### Known limitations

- Timestamps that are wrong but within `max_future_skew` still move the watermark.
- The folder keeps full history unless `retention` or `max_groups` is set, so memory grows
  without bound by default.
- Memory in queues is bounded in batches, not bytes, and workers' own windows
  (`engine_retention`) are not governed. See `docs/memory-governor.md`.
- Snapshots published to subscribers are pinned until the subscriber reads them; a subscriber
  that stops reading eventually stalls the pipeline.
- Persistence logs the input, not aggregate state, because accreta cannot serialise state yet. The
  log is never compacted and recovery replays all of it. One process per log directory.
- `KeySharded` cannot spread one hot series over several workers, and a quiet shard holds the
  watermark back until `idle_timeout`. The worker count is part of the mapping.
- `flush` waits behind queued data and behind a full subscription channel; use `flush_timeout`
  to bound it.
