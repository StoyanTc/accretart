//! Choosing which worker receives data.

use std::sync::atomic::{AtomicUsize, Ordering};

use accreta::DimensionId;

use crate::batch::Observation;

/// Whether a [`Partitioner`] routes whole batches or single observations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Granularity {
    /// One decision per batch, from [`Partitioner::select`]. Cheapest: the batch is queued whole.
    Batch,
    /// One decision per observation, from [`Partitioner::shard`]. The producer splits each batch
    /// into one part per worker before queueing, so a series can be kept on one worker.
    Sample,
}

/// Decides which worker receives data.
///
/// The default, [`RoundRobin`], routes whole batches in turn and relies on the merging rollup to
/// combine per-worker state by dimension *value*, so any worker may see any series.
/// [`KeySharded`] routes each observation by a hash of its key, so a series always lands on the
/// same worker.
pub trait Partitioner: Send + Sync + 'static {
    /// Batch-level or sample-level routing. Default [`Granularity::Batch`].
    fn granularity(&self) -> Granularity {
        Granularity::Batch
    }

    /// Index in `0..workers` of the worker that should receive the next batch. Used under
    /// [`Granularity::Batch`].
    fn select(&self, workers: usize) -> usize;

    /// Index in `0..workers` of the worker that should receive `observation`. Used under
    /// [`Granularity::Sample`]; the default delegates to [`Partitioner::select`].
    fn shard(&self, observation: &Observation, workers: usize) -> usize {
        let _ = observation;
        self.select(workers)
    }
}

/// Cycle through workers in order, one whole batch at a time.
#[derive(Debug, Default)]
pub struct RoundRobin {
    next: AtomicUsize,
}

impl Partitioner for RoundRobin {
    fn select(&self, workers: usize) -> usize {
        self.next.fetch_add(1, Ordering::Relaxed) % workers.max(1)
    }
}

/// Route each observation by a hash of its dimension values, so one series always goes to the
/// same worker.
///
/// What that buys: workers hold disjoint sets of series, so memory is spread across them instead of
/// duplicated, and a worker's engine does less work per sample. What it costs: a splitting pass in
/// the producer, and exposure to *hot keys*. A single series cannot be spread over several
/// workers, so a series that dominates the load saturates its worker. Prefer [`RoundRobin`] when
/// the load is skewed. Quiet shards also hold the watermark back until `idle_timeout`.
///
/// The hash is FNV-1a with a final mix, written out here so the mapping stays the same across
/// Rust versions and processes.
///
/// ```
/// use accreta::aggregate_set::Schema;
/// use accreta::aggregates::Sum;
/// use accretart::{Batch, KeySharded, Runtime};
/// use chrono::{TimeZone, Utc};
///
/// let mut builder = Schema::builder();
/// builder.dimension("host").measure("value").with::<Sum<f64>>();
/// let schema = builder.build().unwrap();
///
/// let runtime = Runtime::builder(schema)
///     .workers(4)
///     .partitioner(KeySharded::new())
///     .build()
///     .unwrap();
///
/// // One series, a hundred samples, in a hundred separate batches.
/// let t0 = Utc.with_ymd_and_hms(2026, 3, 15, 10, 0, 0).unwrap();
/// let producer = runtime.producer();
/// for _ in 0..100 {
///     let mut batch = Batch::new();
///     batch.push(t0, [1.0], ["web-1"]);
///     producer.submit(batch).unwrap();
/// }
/// runtime.flush().unwrap();
///
/// // All of it went to a single worker.
/// let busy = runtime.worker_stats().iter().filter(|w| w.applied > 0).count();
/// assert_eq!(busy, 1);
/// ```
#[derive(Debug, Clone, Default)]
pub struct KeySharded {
    dimensions: Option<Vec<usize>>,
}

impl KeySharded {
    /// Shard on every dimension: a series is one distinct combination of all dimension values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Shard on a subset of dimensions, such as only `host`. All series that share those values
    /// go to the same worker, which keeps related series together.
    pub fn by_dimensions(dimensions: impl IntoIterator<Item = DimensionId>) -> Self {
        Self {
            dimensions: Some(dimensions.into_iter().map(|d| usize::from(d.0)).collect()),
        }
    }

    fn hash(&self, observation: &Observation) -> u64 {
        let mut h = 0xcbf2_9ce4_8422_2325_u64;
        match &self.dimensions {
            None => observation
                .dimensions()
                .iter()
                .for_each(|v| feed(&mut h, v)),
            Some(selected) => {
                for &i in selected {
                    if let Some(v) = observation.dimensions().get(i) {
                        feed(&mut h, v);
                    }
                }
            }
        }
        // FNV-1a's low bits are weak; mix before taking a remainder.
        h ^= h >> 33;
        h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
        h ^ (h >> 33)
    }
}

/// One FNV-1a step per byte, then a separator so `["ab", "c"]` and `["a", "bc"]` differ.
fn feed(h: &mut u64, value: &str) {
    for &byte in value.as_bytes() {
        *h ^= u64::from(byte);
        *h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    *h ^= 0xff;
    *h = h.wrapping_mul(0x0000_0100_0000_01b3);
}

impl Partitioner for KeySharded {
    fn granularity(&self) -> Granularity {
        Granularity::Sample
    }

    fn select(&self, _workers: usize) -> usize {
        0
    }

    fn shard(&self, observation: &Observation, workers: usize) -> usize {
        (self.hash(observation) % workers.max(1) as u64) as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};

    fn obs(dimensions: &[&str]) -> Observation {
        let t = Utc.with_ymd_and_hms(2026, 3, 15, 10, 0, 0).unwrap();
        Observation::new(t, [1.0], dimensions.iter().copied())
    }

    #[test]
    fn the_same_key_always_maps_to_the_same_worker() {
        let sharded = KeySharded::new();
        let first = sharded.shard(&obs(&["web-1", "eu"]), 7);
        for _ in 0..100 {
            assert_eq!(sharded.shard(&obs(&["web-1", "eu"]), 7), first);
        }
    }

    #[test]
    fn value_boundaries_matter() {
        let sharded = KeySharded::new();
        assert_ne!(
            sharded.hash(&obs(&["ab", "c"])),
            sharded.hash(&obs(&["a", "bc"]))
        );
    }

    #[test]
    fn selecting_dimensions_ignores_the_others() {
        let by_host = KeySharded::by_dimensions([DimensionId(0)]);
        assert_eq!(
            by_host.hash(&obs(&["web-1", "eu"])),
            by_host.hash(&obs(&["web-1", "us"]))
        );
        assert_ne!(
            by_host.hash(&obs(&["web-1", "eu"])),
            by_host.hash(&obs(&["web-2", "eu"]))
        );
    }

    #[test]
    fn keys_spread_over_the_workers() {
        let sharded = KeySharded::new();
        let mut counts = [0usize; 4];
        for i in 0..4_000 {
            counts[sharded.shard(&obs(&[&format!("host-{i}")]), 4)] += 1;
        }
        // A fair spread is about 1000 each; allow generous slack.
        assert!(
            counts.iter().all(|&c| (800..1200).contains(&c)),
            "{counts:?}"
        );
    }
}
