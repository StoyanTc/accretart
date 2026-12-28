//! Runtime configuration.

use std::sync::Arc;
use std::time::Duration;

use accreta::{BucketLevel, Retention};

use crate::clock::{Clock, SystemClock};
use crate::guard::CardinalityPolicy;

/// What happens when the target worker's queue is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OverloadPolicy {
    /// Block the producer until there is room. Backpressure reaches the caller.
    #[default]
    Block,
    /// Return [`SubmitError::Full`](crate::SubmitError::Full) with the batch.
    Reject,
    /// Discard the batch, counting its observations in
    /// [`RuntimeStats::dropped_samples`](crate::RuntimeStats::dropped_samples).
    DropNewest,
}

/// Validated settings, produced by the builder.
#[derive(Clone)]
pub(crate) struct Config {
    pub workers: usize,
    pub queue_capacity: usize,
    pub folder_queue_capacity: usize,
    pub seal_interval: Duration,
    pub snapshot_interval: Duration,
    pub overload: OverloadPolicy,
    pub engine_retention: Retention,
    pub retention: Retention,
    pub close_levels: Vec<BucketLevel>,
    pub allowed_lateness: Duration,
    pub idle_timeout: Option<Duration>,
    pub close_on_shutdown: bool,
    pub clock: Arc<dyn Clock>,
    pub subscription_capacity: usize,
    pub max_future_skew: Option<Duration>,
    pub dimension_limit: Option<usize>,
    pub dimension_limits: Vec<(usize, usize)>,
    pub cardinality_policy: CardinalityPolicy,
    pub max_groups: Option<usize>,
    pub shed_tiers: Vec<Retention>,
    pub governor_interval: Duration,
}

impl Config {
    pub(crate) fn defaults() -> Self {
        Self {
            workers: std::thread::available_parallelism().map_or(1, |n| n.get()),
            queue_capacity: 1024,
            folder_queue_capacity: 256,
            seal_interval: Duration::from_millis(100),
            snapshot_interval: Duration::from_millis(250),
            overload: OverloadPolicy::Block,
            // Workers only need a short window at second resolution: the folder keeps the full
            // history, so workers can discard what they have already handed over.
            engine_retention: Retention::new()
                .keep(BucketLevel::Second, chrono::Duration::minutes(10)),
            retention: Retention::new(),
            close_levels: BucketLevel::ALL[1..].to_vec(),
            allowed_lateness: Duration::from_secs(5),
            idle_timeout: Some(Duration::from_secs(5)),
            close_on_shutdown: true,
            clock: Arc::new(SystemClock),
            subscription_capacity: 1024,
            max_future_skew: Some(Duration::from_secs(3600)),
            dimension_limit: None,
            dimension_limits: Vec::new(),
            cardinality_policy: CardinalityPolicy::default(),
            max_groups: None,
            shed_tiers: Vec::new(),
            governor_interval: Duration::from_secs(1),
        }
    }
}
