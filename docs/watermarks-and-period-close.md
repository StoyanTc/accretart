# Watermarks and period close

How accretart decides that a time period is complete, and what it does about data that arrives
afterwards.

## Terms

- **Seal** (accreta's word): a worker detaches its pending contributions into an owned batch.
  Happens on a timer. Says nothing about time periods.
- **Close** (accretart's word): the watermark has passed a period's end, so the period is expected
  to be complete.
- **Revise**: data landed in a period that was already closed.

## The watermark

Each worker tracks the newest event time it has ingested (its *progress*) and sends it to the
folder with every sealed batch. The folder computes

```text
watermark = min(progress of active workers) - allowed_lateness
```

and keeps the maximum value it has ever computed, so the watermark never moves backwards.

Active means: not idle. A worker is idle when more than `idle_timeout` has passed on the
runtime's `Clock` since it last reported data. Two rules cover the edges:

- A worker that has **never reported** holds the watermark back, until it reports or until
  `idle_timeout` has passed since the runtime started. With `idle_timeout = None` the runtime
  waits for every worker, forever.
- If **every** worker is idle there is nothing to base a watermark on, and it stays where it is.
  The last periods then close at shutdown (`close_on_shutdown`) rather than by watermark.

Only the data itself moves the watermark. The clock only decides who is idle.

## Closing

On every folder tick (`snapshot_interval`):

1. Publish a new snapshot if anything was applied.
2. Compute the new watermark.
3. For each close level, find the periods that hold data and whose end lies in
   `(previous watermark, new watermark]`. Those are `closed`.
4. Send one `PeriodUpdate` with a snapshot that contains the data of every period it names.

Periods with no data are never reported: an empty minute is not an event.

## Late data

A sample can arrive after its period closed. accreta folds it in without double counting, so
nothing is lost and nothing needs a special path. To tell consumers, each worker records which
finest-close-level periods its pending contributions touched, and the folder compares those with
the watermark *as it stood at the previous tick*. Touched periods that were already closed are
reported in `revised`, together with the coarser periods that contain them.

A revised period may never have been reported closed: a late sample can create a period that had
no data when the watermark passed it.

Samples older than the worker's second-resolution window (`engine_retention`) are folded into the
coarser levels only; they still count and they still produce a revision.

## End of input

At shutdown the folder applies everything still queued, runs a final tick, and, with
`close_on_shutdown`, reports every period that is still open with `CloseReason::EndOfInput`.
Set `close_on_shutdown(false)` for a runtime that will be restarted over the same stream, once
persistence exists to carry state across the restart.

## Known risks

- **Bad timestamps.** One far-future timestamp from any producer would move the watermark with it
  and close every period before it. `max_future_skew` (default one hour) refuses such samples
  before they reach the engine; see `docs/memory-governor.md`. With the check disabled the
  folder stays responsive (it scans existing buckets when the jump is large), but the periods
  are announced as closed and later data for them is revised. Timestamps that are wrong but
  *within* the skew still count.
- **Skewed batches.** Round-robin gives each worker a different subset of batches, so workers'
  progress can differ. The slowest worker decides, which is the safe choice, at the cost of
  closing later.
- **Slow subscribers.** Updates carry snapshots and the subscription channel is bounded. A reader
  that stops draining eventually blocks the folder.
