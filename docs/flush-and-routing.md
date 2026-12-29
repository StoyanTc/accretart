# Flush and routing

Two features that change *when* data becomes visible and *where* it is processed.

## `flush`

The runtime publishes on timers: workers seal every `seal_interval`, the folder publishes a
snapshot and re-evaluates the watermark every `snapshot_interval`. So a snapshot taken right after
`submit` can be behind. `Runtime::flush` closes that gap on demand.

### What it guarantees

When `flush` returns `Ok`, every batch whose `Producer::submit` returned `Ok` *before `flush` was
called* has been ingested, folded and published:

- `Runtime::snapshot()` includes it, without waiting for the next interval.
- The periods it closed or revised have been delivered to every subscription, so
  `Subscription::try_recv` finds them without blocking.
- `RuntimeStats` and `WorkerStats` include it.

Batches submitted while the flush is running may or may not be included.

With persistence configured, `flush` is also the **durability point**: it syncs every worker's
log before returning, and returns `FlushError::Persistence` if a log could not be written or
synced. See `docs/persistence.md`.

### What it does not do

It is a barrier, not a shutdown. Nothing is closed by end of input, the watermark follows its usual
rules (slowest active worker, allowed lateness, idle timeout), and the runtime carries on. A
minute that is still open after the flush stays open.

### How it works

`flush` sends a control message into every worker's queue. It travels behind the batches already
queued, whatever the overload policy. A worker that reaches it seals what it has ingested, sends
that to the folder, and then sends the barrier on the same channel. The channel is ordered, so by
the time the folder has seen every worker's barrier it has applied everything sealed before them.
The folder then runs one tick (publish, govern, watermark, announce) and releases the caller.

### Cost and failure modes

- One extra seal per worker per flush. Use it where the result is needed (a test, a request that
  must read its own data), not after every batch.
- It waits for the queues ahead of it, so under heavy load it takes as long as draining them.
- It blocks if a subscription channel is full, because the folder blocks on delivery. That is the
  same backpressure as everywhere else; `flush_timeout` bounds the wait and returns
  `FlushError::Timeout`. The flush still completes later.
- If a worker or the folder thread has died (a panic), `flush` returns `FlushError::PipelineDown`
  instead of waiting forever.
- Flushing and shutting down exclude each other at the type level: `flush` takes `&Runtime`,
  `shutdown` takes the runtime by value.

## Routing

A `Partitioner` decides which worker receives data. It routes either whole batches
(`Granularity::Batch`, `Partitioner::select`) or single observations (`Granularity::Sample`,
`Partitioner::shard`).

| | `RoundRobin` (default) | `KeySharded` |
|---|---|---|
| Granularity | batch | sample |
| Producer cost | one queue operation | splits the batch, one queue operation per worker touched |
| Load balance | even, whatever the data | follows the data: a hot series loads one worker |
| State per worker | a piece of every series | disjoint sets of series |
| Worker memory | a series may be held by several workers until merged | each series is held by one worker |
| Watermark | workers progress together | a quiet shard lags until `idle_timeout` |

Choose `RoundRobin` when load is skewed or unpredictable, `KeySharded` when there are many series
of similar weight and you want to keep per-worker state small and disjoint.

### `KeySharded`

Hashes the dimension values (FNV-1a with a final mix, spelled out in the code so it stays the same
across Rust versions and processes) and takes the remainder by the number of workers. `new()`
hashes every dimension; `by_dimensions([...])` hashes a subset, which keeps related series, such
as all regions of one host, together. A separator between values keeps `["ab", "c"]` and
`["a", "bc"]` apart.

Changing the number of workers changes the mapping. Nothing is persisted, so this only matters
once state survives restarts.

### Partial acceptance

Under sample-level routing a batch is split and the parts are queued independently, so a submit
can be accepted in part. With `OverloadPolicy::Reject`, `SubmitError::Full` carries back **only the
observations that were refused**; the rest are already queued and must not be sent again. Counters
follow the same split: `submitted_batches` counts queued batches (one submitted batch can become
several), and `submitted_samples + rejected_samples` still equals the samples offered.

### Per-worker visibility

`Runtime::worker_stats` returns each worker's counters. Under key sharding a hot series shows up as
one worker far ahead of the others; under round-robin the counts stay level. The ingest counters
refresh when a worker seals, so call `flush` first for exact figures.

### Custom partitioners

Implement `Partitioner`. For batch-level routing implement `select`; for sample-level routing
return `Granularity::Sample` and implement `shard`, using `Observation::dimensions()` and
`Observation::timestamp()` to decide. `shard` runs on the producer's thread for every
observation, so keep it cheap.
