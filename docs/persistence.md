# Persistence

How accretart keeps data across a restart, what that does and does not promise, and how to write
another backend.

## What is persisted, and why that

accreta folds, merges and rolls up aggregate state, but 0.7 cannot write that state out: it
exposes a stable `SchemaId` and `Schema::descriptor()`, and nothing that serialises the
aggregates, buckets or dictionaries. So accretart persists the **input** instead.

Each worker appends every batch it admits to its own log, then folds it. After a crash or a
restart the runtime replays those logs through the normal pipeline and arrives at the same state.

```text
submit --> worker queue --> [admission] --> append to log --> fold into the engine
                                               |
              next start:  replay the log ---->+--> the same pipeline, not logged again
```

What is logged is what was *admitted*: samples refused by the future-skew limit or the value
limit are not in the log, and a value folded into the overflow label is logged as the label. So
replay needs no judgement calls and reproduces the state.

## What is durable when

`submit` returning `Ok` means the batch is queued, not that it is on disk. Workers append in the
background and the backend decides when to sync.

| Event | Durable? |
|---|---|
| `submit` returns `Ok` | no, only queued |
| the record has been appended | in the backend's buffer or the OS cache; lost if the process dies and the policy has not synced it |
| `Runtime::flush` returns `Ok` | **yes**: everything submitted before it was appended and synced |
| `Runtime::shutdown` or drop | yes: workers append what is queued and sync before they exit |
| `FileLog` with `SyncPolicy::Interval(d)` | at most about `d` of data at risk, plus any quiet time before the next append |
| `FileLog` with `SyncPolicy::EveryRecord` | at most the record being written |

If a backend fails to append or sync, ingestion carries on (the log is a safety net, not a gate),
the failure is counted in `RuntimeStats::persistence_errors`, and the next `flush` returns
`FlushError::Persistence` with the first message. It is reported once; a flush with nothing new
to log is clean. A program that needs durability must check the result of `flush`.

## Recovery

`RuntimeBuilder::build` does the following when a persistence backend is configured:

1. Opens a writer per worker. Failure is `BuildError::Persistence`.
2. Replays everything earlier runs wrote, through the same queues as live data, with the
   usual backpressure. Replayed batches are **not logged again**, so restarting repeatedly never
   duplicates data. The future-skew check is skipped (the data is old by definition); the value
   limit still applies, so tightening it between runs takes effect on replay.
3. Flushes. When `build` returns, the state is published and `snapshot()` is complete.

Failure is `BuildError::Recovery`, and no runtime is returned.

**Between runs you may change** the worker count, the partitioner, retention, limits, close
levels and every interval. **You may not change the schema**: replay refuses with
`PersistenceError::SchemaMismatch`, because the records would mean something else.

### Closed periods after a restart

While the log is replayed the folder announces nothing and leaves the watermark alone. When
recovery ends, one update lists every period the replayed data closed. A subscription made with
`Runtime::subscribe` after `build` does not see it; make it before, with
`RuntimeBuilder::with_subscription`. Treat the update as a repeat of what you saw before the
restart: a period's identity (`Period { level, start }`) is stable, so a consumer that keys on it
is idempotent.

### Damage

| What the replay finds | Result |
|---|---|
| a half-written or corrupt **final** record of a worker's last segment | tolerated, counted in `recovered_torn_tails`; everything before it is replayed |
| damage anywhere else | `PersistenceError::Corrupt`, `build` fails |
| a segment written for another schema | `SchemaMismatch` |
| an unknown format version | `UnsupportedFormat` |

A torn tail is what a crash in the middle of a write leaves, so a non-zero count after a crash is
normal. Damage in the middle of the last segment also reads as a torn tail and discards what
follows it in that segment; the count tells you it happened.

## `FileLog`

```rust
let log = FileLog::new("data/accretart")?
    .sync_policy(SyncPolicy::Interval(Duration::from_secs(1)))
    .segment_bytes(64 * 1024 * 1024);
let runtime = Runtime::builder(schema).persistence(log).build()?;
```

One directory holds every segment of every run and worker:

```text
00000001-w000-000000.log      run 1, worker 0, first segment
00000001-w000-000001.log      run 1, worker 0, next segment
00000002-w000-000000.log      run 2: each start writes under a new run number
```

`FileLog::new` only reads the directory. It never modifies or deletes an existing file; replay
reads the older runs and writers create new files with `create_new`. Segments are created on the
first append, so an idle worker leaves nothing behind.

**One process per directory.** Two processes sharing a directory can pick the same run number and
collide; `create_new` stops them overwriting each other but their appends would fail.

Segment format (version 1), little-endian:

```text
header:  "accretart-log" (13 bytes) | format u16 | descriptor length u64 | descriptor
frame:   length u32 | crc32 u32 | record bytes          (repeated)
```

The descriptor is `Schema::descriptor()`, compared byte for byte on replay. CRC-32 is the IEEE
polynomial (the one zip and PNG use).

## The record format

A record is one admitted batch. It is the same for every backend, so a backend only stores bytes.
Version 1:

```text
version u8 (= 1) | samples u32 | per sample:
  seconds i64 | nanos u32
  measures u16, each: tag u8 (1 = i64, 2 = u64, 3 = f64) + 8 bytes
  dimensions u16, each: length u32 + UTF-8 bytes
```

Decoding checks every length before using it, so a damaged record is an error, never a panic or a
huge allocation.

## Writing a backend

Implement `Persistence` (the store) and `LogWriter` (one worker's log). See
`examples/custom_persistence.rs` for a complete wrapper. The contract:

- `open_writer(worker, schema)` returns a writer for this run. It must not modify what earlier
  runs wrote.
- `LogWriter::append` may buffer. `sync` makes everything appended so far durable and returns
  only when it is.
- Records must come back from `replay` in the order each writer appended them. Order *between*
  writers does not matter: aggregation is commutative.
- `replay` is called once, before any writer of this run has appended, and must not return this
  run's records. Store the schema's descriptor with the data and return `SchemaMismatch` if it
  differs.
- Tolerate and count a torn final write; fail on other damage.
- Both traits are called from worker threads, so they must be `Send` (and `Persistence` `Sync`).

`MemoryLog` is the smallest working example and is what the doctests and many tests use.

## Limits, and where this goes next

- **The log only grows.** Nothing is compacted or deleted, and recovery time is proportional to
  the whole log, however short the retention. Without state snapshots there is nothing to
  truncate the log *to*.
- **State checkpoints need accreta.** To write a checkpoint accreta would have to expose a codec
  for each aggregate (and the buckets and dictionaries around them). When it does, the seam grows
  additively: new methods on `Persistence` with default implementations that do nothing, so
  existing backends keep working, and the log can then be truncated up to the checkpoint.
- **No per-submit durability.** A mode where `submit` waits for the sync (group commit) fits the
  same traits but is not implemented.
- **Recovery is not incremental.** Replay feeds the same queues as live data, so a very large log
  means a long `build`.

A natural split between editions follows the traits: the open-source core owns the seam, the
record format and `FileLog`; an enterprise backend can bring a replicated or remote log, group
commit, encryption, retention and, once accreta can serialise state, checkpoints.
