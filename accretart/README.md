# accretart

An embeddable runtime for [accreta](https://crates.io/crates/accreta).

- `Runtime::builder(schema)` starts N worker threads, each with its own accreta `Engine`, and a
  folder thread that merges their output by dimension value.
- `Producer` handles submit `Batch`es into bounded queues, with `Block`, `Reject` or
  `DropNewest` overload policies.
- `Runtime::snapshot()` returns the latest published `RollupSnapshot` without blocking anything.
- A watermark (the slowest active worker's newest event time minus an allowed lateness) closes
  periods; `Runtime::subscribe()` delivers closed and revised periods with a consistent snapshot.

- Safeguards: a future-skew limit, per-dimension value limits and a group budget with retention
  shedding keep bad input and growth in check.

- Reading never needs a shutdown: `runtime.flush()?` then `runtime.snapshot()` reads a consistent,
  lock-free point-in-time view while the runtime keeps running. Do not hold a snapshot for long;
  it pins the buckets that change after it was taken. See the repository README.
- `Runtime::flush()` makes everything submitted so far visible; `KeySharded` keeps each series on
  one worker, `RoundRobin` spreads whole batches.

- `persistence(FileLog::new(dir)?)` logs what the workers ingest and replays it on the next start;
  `flush()` is the durability point. accreta cannot yet write state out, so the input is logged.

Examples are in [`examples/`](examples): `basic`, `multi_producer`, `period_close`, `governor`,
`flush`, `key_sharded`, `persistence`, `custom_persistence`.
Run one with `cargo run --example basic`.

See the [crate documentation](https://docs.rs/accretart) for an example and the
[repository](https://github.com/StoyanTc/accretart) for the design notes.

Licensed under either of Apache License, Version 2.0 or MIT license at your option.
