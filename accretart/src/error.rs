//! Error types.

use thiserror::Error;

use crate::batch::Batch;
use crate::persistence::PersistenceError;

/// Why [`RuntimeBuilder::build`](crate::RuntimeBuilder::build) failed.
#[derive(Debug, Error)]
pub enum BuildError {
    /// `workers` was zero.
    #[error("the runtime needs at least one worker")]
    ZeroWorkers,
    /// A queue capacity was zero.
    #[error("{0} must be greater than zero")]
    ZeroCapacity(&'static str),
    /// A per-dimension limit names a dimension the schema does not have.
    #[error("dimension {0} does not exist in the schema")]
    UnknownDimension(usize),
    /// The persistence backend could not open a log for a worker.
    #[error("could not open the log: {0}")]
    Persistence(PersistenceError),
    /// Replaying the log from earlier runs failed. The data it holds was not loaded.
    #[error("recovery failed: {0}")]
    Recovery(PersistenceError),
    /// A thread could not be started.
    #[error("failed to spawn a runtime thread: {0}")]
    Spawn(#[from] std::io::Error),
}

/// Why a batch was not accepted. The batch is handed back so the caller can retry or discard it.
#[derive(Debug, Error)]
pub enum SubmitError {
    /// The target worker's queue is full and the overload policy is
    /// [`OverloadPolicy::Reject`](crate::OverloadPolicy::Reject).
    #[error("worker queue is full")]
    Full(Batch),
    /// The runtime has shut down.
    #[error("runtime has shut down")]
    ShutDown(Batch),
}

/// Why [`Runtime::flush`](crate::Runtime::flush) did not complete.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum FlushError {
    /// A worker or the folder thread has stopped, which only happens if it panicked, so the data
    /// in front of the flush may never be folded.
    #[error("a runtime thread has stopped")]
    PipelineDown,
    /// The timeout given to [`Runtime::flush_timeout`](crate::Runtime::flush_timeout) elapsed.
    /// The flush is still in progress and will finish on its own.
    #[error("the flush did not finish in time")]
    Timeout,
    /// Everything submitted is visible, but the log could not be written or synced, so it is not
    /// durable. The message is the first failure since the previous flush.
    #[error("persistence failed: {0}")]
    Persistence(String),
}
