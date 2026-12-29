//! Counters exposed by the runtime.

/// A point-in-time copy of the runtime's counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RuntimeStats {
    /// Batches accepted into a worker queue. Under sample-level routing (see
    /// [`KeySharded`](crate::KeySharded)) one submitted batch becomes one queued batch per worker
    /// it touches.
    pub submitted_batches: u64,
    /// Observations in the accepted batches.
    pub submitted_samples: u64,
    /// Batches refused under [`OverloadPolicy::Reject`](crate::OverloadPolicy::Reject).
    pub rejected_batches: u64,
    /// Observations refused under `Reject`.
    pub rejected_samples: u64,
    /// Observations discarded under [`OverloadPolicy::DropNewest`](crate::OverloadPolicy::DropNewest).
    pub dropped_samples: u64,
    /// Observations a worker's engine placed at second resolution.
    pub applied: u64,
    /// Observations older than the engine's second window, folded into coarser levels only.
    pub late_folded: u64,
    /// Observations older than every retention window, which contributed nothing.
    pub expired: u64,
    /// Observations the engine refused as malformed (wrong measure or dimension count or type).
    pub malformed: u64,
    /// Sealed batches workers handed to the folder.
    pub batches_sealed: u64,
    /// Sealed batches the folder applied.
    pub batches_folded: u64,
    /// Sealed batches the folder could not apply. Anything above zero indicates a bug.
    pub apply_errors: u64,
    /// Periods reported closed, by watermark or at the end of input.
    pub periods_closed: u64,
    /// Periods reported revised after they had closed.
    pub periods_revised: u64,
    /// Observations dated further ahead of the wall clock than `max_future_skew` allows.
    pub future_rejected: u64,
    /// Observations refused because a dimension value would exceed its limit, under
    /// [`CardinalityPolicy::Reject`](crate::CardinalityPolicy::Reject).
    pub cardinality_rejected: u64,
    /// Observations kept with an overflow label in place of a dimension value, under
    /// [`CardinalityPolicy::Overflow`](crate::CardinalityPolicy::Overflow).
    pub cardinality_overflowed: u64,
    /// Group entries across every bucket of the published history, as last measured by the
    /// memory governor. Zero when no `max_groups` budget is configured.
    pub groups: u64,
    /// How many of the configured shed tiers are in force right now (0 = the base retention).
    /// The governor steps back down once shedding has brought usage under 80 % of the budget, so
    /// use [`RuntimeStats::sheds`] to learn whether it has ever acted.
    pub shed_tier: u64,
    /// How many times a shed tier has been put in force.
    pub sheds: u64,
    /// `true` while the budget is exceeded even with every shed tier applied, so new dimension
    /// values are being refused.
    pub under_pressure: bool,
    /// Records (admitted batches) workers have appended to the log.
    pub persisted_records: u64,
    /// Observations in those records.
    pub persisted_samples: u64,
    /// Appends or syncs that failed. Ingestion carries on, but those observations may not be
    /// durable. See [`FlushError::Persistence`](crate::FlushError::Persistence).
    pub persistence_errors: u64,
    /// Records read back from the log at startup.
    pub recovered_batches: u64,
    /// Observations in the recovered records. They are folded like submitted ones, so with
    /// persistence every observation is accounted for once in `submitted_samples + recovered_samples`.
    pub recovered_samples: u64,
    /// Logs whose final write was incomplete and was ignored during recovery.
    pub recovered_torn_tails: u64,
}

/// One worker's counters, from [`Runtime::worker_stats`](crate::Runtime::worker_stats).
///
/// Useful for seeing how evenly the [`Partitioner`](crate::Partitioner) spreads the load: with
/// [`KeySharded`](crate::KeySharded) a hot series shows up as one worker far ahead of the rest.
/// The ingest counters are refreshed each time the worker seals, so they trail by up to
/// `seal_interval` unless [`Runtime::flush`](crate::Runtime::flush) has just run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WorkerStats {
    /// Observations placed at second resolution.
    pub applied: u64,
    /// Observations older than the engine's second window, folded into coarser levels only.
    pub late_folded: u64,
    /// Observations older than every retention window.
    pub expired: u64,
    /// Observations the engine refused as malformed.
    pub malformed: u64,
    /// Observations refused by the future-skew limit.
    pub future_rejected: u64,
    /// Observations refused by a dimension value limit.
    pub cardinality_rejected: u64,
    /// Observations kept under the overflow label.
    pub cardinality_overflowed: u64,
    /// Batches this worker has sealed and handed to the folder.
    pub batches_sealed: u64,
}

impl WorkerStats {
    /// Every observation this worker has dealt with, whatever the outcome.
    pub fn processed(&self) -> u64 {
        self.applied
            + self.late_folded
            + self.expired
            + self.malformed
            + self.future_rejected
            + self.cardinality_rejected
    }
}
