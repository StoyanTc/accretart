# Contributing to accretart

Thanks for taking a look at the project. This document covers the basics of getting set up and
what's expected of a change before it's reviewed.

## Getting set up

```sh
git clone <repo-url>
cd accretart
cargo build
cargo test
```

The workspace builds against the published `accreta` crate. The minimum supported Rust version is
1.89.

## Before opening a PR

- **`cargo test`** passes, including doctests (`cargo test --doc`).
- **`cargo fmt --all`** has been run (CI checks `cargo fmt --all -- --check`).
- **`cargo clippy --workspace --all-targets --all-features -- -D warnings`** is clean.
- **`cargo doc --no-deps`** builds without warnings. Every public item (struct, enum, trait,
  function, method, and enum variant) should have a doc comment; see [Documentation
  conventions](#documentation-conventions) below.
- **`cargo run --example <name>`** still works for each program in `accretart/examples/`, and
  its output still makes sense. Examples are documentation that runs; update them when an API
  they use changes. Examples read the way real code should: `flush()`, then `snapshot()`, with
  the runtime still running. Shut down in an example only where the end of the input is the
  point, such as reporting the last open period.
- **`CHANGELOG.md`** has an entry under `[Unreleased]` for any user-visible change.

## Documentation conventions

rustdoc is the primary source of truth for how the API behaves, so doc comments are part of the
change, not an afterthought:

- Every `pub` item needs a `///` doc comment. For structs and enums, document the type itself
  and, where it isn't obvious from the name, its fields or variants.
- If a doc comment describes behavior (blocking, ordering, what happens on overload or
  shutdown), it has to match what the code does. A doc comment that drifted out of sync with its
  implementation is treated as a bug.
- Code examples inside doc comments should compile and run as written. Prefer a runnable example
  over `ignore` or `no_run`.
- Use the vocabulary the crate uses. *Seal* is accreta's word for a worker detaching its pending
  contributions. *Close* means a period is complete because the watermark passed its end. Keep
  the two apart.

## Testing concurrent code

The runtime is multi-threaded, so tests have to be deterministic without being slow:

- Never wait with a fixed `sleep` and then assert. Poll for the condition with a deadline (see
  `wait_until` in `tests/watermark.rs`) and fail with a message naming what was awaited.
- Test idle-worker behavior with `ManualClock`, not by sleeping past a timeout.
- Use a scripted `Partitioner` when a test needs a specific batch to reach a specific worker.
- Assert accounting invariants, not just happy-path totals: every submitted sample is applied,
  late-folded, expired, malformed, rejected or dropped, and the counters must add up.
- Run a new concurrency test in a loop (`for i in $(seq 1 30); do cargo test --test <name>; done`)
  before opening the PR. A test that fails once in thirty runs is a bug in the test or the code.

## Design rules

- The core must not depend on an async runtime. Async adapters belong in separate crates.
- Anything needed for correctness (watermark and close semantics, late-data handling,
  backpressure, memory limits) lives in the core crate. Extension points are traits
  (`Partitioner`, `Clock`, and the ones to come) so other crates can add behavior without forking
  the core.
- Data that crosses a thread boundary or a crate boundary is owned and serializable in
  principle: no borrowed references, no closures in messages.
- Changes to watermark or period-close behavior need a test in `tests/watermark.rs` and an update
  to `docs/watermarks-and-period-close.md`.
- Changes to `flush` or routing need tests in `tests/flush.rs` or `tests/routing.rs` and an update
  to `docs/flush-and-routing.md`. A new `Partitioner` behavior needs a test that every submitted
  sample is still accounted for, including under `OverloadPolicy::Reject`.
- The record format and the `FileLog` segment format are persisted data. Never change what an
  existing version means: add a new version, keep reading the old one, and add a test that reads
  bytes written by the old version. Changes to persistence need tests in
  `tests/persistence.rs` and an update to `docs/persistence.md`.
- Changes to limits, budgets or input validation need a test in `tests/governor.rs` and an update
  to `docs/memory-governor.md`. Every submitted sample must stay accounted for: add any new
  outcome to the invariant in those tests.

## Commit messages

Keep the first line under ~72 characters and written in the imperative mood ("Add idle timeout to
the watermark", not "Added" or "Adds"). Explain *why* in the body when the change isn't
self-evident from the diff.

## Licensing

accretart is licensed under either of Apache License 2.0 or MIT, at your option. Unless you
explicitly state otherwise, any contribution you intentionally submit for inclusion in the project
is licensed under those same terms, with no additional terms or conditions.
