# Memory governor and input limits

What drives memory in accretart, which safeguards bound it, and what each one deliberately does
not cover.

## What memory follows

A group is one distinct combination of dimension values inside one bucket. The published history
holds one group entry per group per bucket per level, so

```text
memory  ~  (group entries across all buckets)  x  (bytes per group for your schema)
```

The sample rate barely matters: a million samples that fall into ten groups cost the same as ten.
What matters is how many distinct dimension combinations there are and how long fine-grained
buckets are kept. An identifier that never repeats (a request id, a session id) turns every sample
into a new group, in every bucket and at every level.

Bytes per group depend on the schema (a `Sum<f64>` is a few bytes, a quantile sketch is much
more). accretart counts group entries rather than guessing bytes. To pick a budget, run
representative data, read `RuntimeStats::groups`, and compare it with the process's resident
memory.

## The safeguards

### 1. Future-skew limit (`max_future_skew`, default one hour)

Checked in the worker, against the runtime's `Clock`, before a sample can reach the engine or
move the watermark. A sample dated later than `now + skew` is discarded and counted in
`future_rejected`. A sample exactly at the limit is accepted.

This protects the watermark, not memory directly, but it belongs here: one bad timestamp decades
ahead closes every period before it and makes every later sample "late". Set `None` to replay
synthetic data dated in the future.

### 2. Dimension value limit (`max_dimension_values`, `max_values_for`)

At most N distinct values per dimension, shared by all workers. Values are admitted first come,
first served. A sample whose value would be the (N+1)th is handled by the policy:

| Policy | Effect | Counted in |
|---|---|---|
| `CardinalityPolicy::Reject` | the whole sample is discarded | `cardinality_rejected` |
| `CardinalityPolicy::Overflow { label }` (default `__other__`) | the value is replaced by the label, the sample still counts | `cardinality_overflowed` |

Admitted values stay admitted for the life of the runtime. The overflow label itself never counts
against the limit.

Cost: a worker keeps a private set of the values it has already seen, so a known value costs one
hash lookup. Only a value the worker has not seen touches the shared registry, and a value that
is already admitted needs just a read lock. During an attack of never-repeating values every
sample takes the shared read lock; that is the degraded path, and it is bounded.

Because each dimension is limited separately, the group count is bounded by the product of the
limits, not by any single one. Limit the dimensions that can carry identifiers.

### 3. Group budget (`max_groups`, `shed_tiers`, `governor_interval`)

Every `governor_interval` (default one second) the folder sums `group_count` over every bucket
of every level of the published history. If the sum exceeds `max_groups`:

1. **Shed resolution.** Move to the next entry of `shed_tiers`: a `Retention` that replaces the
   base retention while it is in force. The oldest buckets at the levels it names are dropped.
   Totals survive because the coarser levels were rolled up before the detail was dropped. Tiers
   are tried in order until the budget is met or they run out.
2. **Freeze admission.** If every tier is in force and the budget is still exceeded, the runtime
   stops admitting new dimension values (`under_pressure`), handling them by the
   `CardinalityPolicy`. Known values keep flowing.

When usage falls to 80 % of the budget or lower, the freeze is lifted first, then tiers are
stepped back one per interval.

Stepping back down is deliberate. Shedding itself drops usage under the budget, and restoring the
wider windows lets history grow again until it fits, so the runtime keeps as much detail as the
budget allows. Windows are measured in time, so the cycle is as slow as the windows are long. Use
`RuntimeStats::sheds` to learn that shedding has happened; `shed_tier` shows only the tier in
force right now.

Tiers *replace* the base retention for the levels they set, so list windows tighter than your
base retention. accreta's `Retention` cannot be read back, so the runtime cannot check this for
you.

## What is not covered

- **Queued input.** Queues are bounded in batches, not bytes. Memory in flight is at most
  `workers x queue_capacity x batch size`, plus `folder_queue_capacity` sealed batches. Keep
  batches a sensible size.
- **Worker windows.** Each worker keeps `engine_retention` (ten minutes at second resolution by
  default) of its own buckets. That window is a trade between late-data tolerance and memory;
  the governor does not adjust it.
- **Pinned snapshots.** A reader or subscriber that holds a snapshot keeps its changed buckets
  alive. A subscriber that stops reading pins one snapshot per queued update.
- **Cross-product growth.** Freezing new *values* does not stop new *combinations* of existing
  values. The product of the dimension limits is the real bound.
- **Retention at the base level.** With no base retention, history grows until the budget acts.
  The budget is the backstop, not a substitute for choosing a retention.
