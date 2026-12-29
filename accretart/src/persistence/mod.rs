//! Durable input: a log of what each worker ingested, and replay of it on startup.
//!
//! accreta can fold, merge and roll up aggregate state, but it cannot yet write that state out, so
//! accretart persists the *input* instead. Each worker appends every batch it admits to its own
//! log before folding it. After a crash or a restart the runtime replays those logs through the
//! normal pipeline and arrives at the same state.
//!
//! Two small traits keep storage out of the core:
//!
//! * [`Persistence`] is the store as a whole. It opens one [`LogWriter`] per worker and replays
//!   everything that was written before.
//! * [`LogWriter`] is one worker's append-only log.
//!
//! Both deal in opaque byte records. accretart owns the record format (see `docs/persistence.md`)
//! so a backend only has to store and return bytes in order. [`FileLog`] is the bundled backend;
//! [`MemoryLog`] keeps records in memory for tests and as the smallest reference implementation.
//!
//! # What durable means
//!
//! A worker appends a batch *after* admission (the future-skew and value-limit checks) and *before*
//! folding it, so the log holds what the state was built from. `submit` returning `Ok` does not by
//! itself mean the batch is on disk: workers append in the background and sync according to the
//! backend's policy. [`Runtime::flush`](crate::Runtime::flush) is the durability point. When it
//! returns `Ok`, every batch submitted before it has been appended *and synced*; if a backend fails
//! to append or sync, the flush returns [`FlushError::Persistence`](crate::FlushError::Persistence).

mod codec;
mod file_log;

use std::sync::{Arc, Mutex};

use accreta::Schema;
use thiserror::Error;

pub(crate) use codec::{decode_record, encode_record};
pub use file_log::{FileLog, SyncPolicy};

/// Why a persistence operation failed.
#[derive(Debug, Error)]
pub enum PersistenceError {
    /// The underlying storage reported an error.
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    /// The log is damaged somewhere other than a torn final write.
    #[error("corrupt log: {0}")]
    Corrupt(String),
    /// The log was written for a different schema than the runtime's.
    #[error("the log was written for a different schema")]
    SchemaMismatch,
    /// The log uses a format this version cannot read.
    #[error("unsupported log format version {0}")]
    UnsupportedFormat(u16),
    /// Any other failure, for custom backends.
    #[error("{0}")]
    Other(String),
}

/// What [`Persistence::replay`] found.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReplayReport {
    /// Records handed to the visitor.
    pub records: u64,
    /// Logs that ended in an incomplete or damaged final write, which was ignored. A crash in the
    /// middle of a write leaves exactly this, so a non-zero count after a crash is expected.
    pub torn_tails: u64,
}

/// A store of input logs: opens a [`LogWriter`] per worker and replays what earlier runs wrote.
///
/// Implementations are shared between the runtime and its workers, so they must be `Send + Sync`.
pub trait Persistence: Send + Sync + 'static {
    /// Open the log that `worker` will append to during this run.
    ///
    /// A new run must not modify what earlier runs wrote: recovery replays those records, and the
    /// new run's own records are separate. `schema` identifies what the records mean; a backend
    /// should store [`Schema::descriptor`] with its data and check it in [`Persistence::replay`].
    fn open_writer(
        &self,
        worker: usize,
        schema: &Schema,
    ) -> Result<Box<dyn LogWriter>, PersistenceError>;

    /// Hand every record written by earlier runs to `visit`, oldest first within each log.
    ///
    /// Called once, before any worker of this run has appended. Records written by this run's own
    /// writers must not be visited. Return [`PersistenceError::SchemaMismatch`] if the stored
    /// records were written for a different schema, and tolerate (and count) a torn final write.
    fn replay(
        &self,
        schema: &Schema,
        visit: &mut dyn FnMut(&[u8]) -> Result<(), PersistenceError>,
    ) -> Result<ReplayReport, PersistenceError>;
}

/// One worker's append-only log.
pub trait LogWriter: Send + 'static {
    /// Append one record. The record may be buffered: it is durable only after
    /// [`LogWriter::sync`] succeeds (or sooner, if the backend's policy says so).
    fn append(&mut self, record: &[u8]) -> Result<(), PersistenceError>;

    /// Make everything appended so far durable.
    fn sync(&mut self) -> Result<(), PersistenceError>;
}

/// A log that lives in memory. Not durable: it exists for tests, and as the smallest example of
/// implementing [`Persistence`].
///
/// Clones share the same records, so keeping a clone and building a second runtime from it
/// simulates a restart.
///
/// ```
/// use accretart::MemoryLog;
///
/// let log = MemoryLog::new();
/// assert!(log.is_empty());
/// let restart = log.clone(); // the same records, as a "restarted" process would see them
/// assert_eq!(restart.len(), log.len());
/// ```
#[derive(Debug, Clone, Default)]
pub struct MemoryLog {
    records: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl MemoryLog {
    /// An empty log.
    pub fn new() -> Self {
        Self::default()
    }

    /// How many records have been appended.
    pub fn len(&self) -> usize {
        self.lock().len()
    }

    /// `true` when nothing has been appended.
    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    /// Total bytes of all records.
    pub fn bytes(&self) -> usize {
        self.lock().iter().map(Vec::len).sum()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<Vec<u8>>> {
        self.records.lock().unwrap_or_else(|e| e.into_inner())
    }
}

struct MemoryWriter {
    log: MemoryLog,
}

impl LogWriter for MemoryWriter {
    fn append(&mut self, record: &[u8]) -> Result<(), PersistenceError> {
        self.log.lock().push(record.to_vec());
        Ok(())
    }

    fn sync(&mut self) -> Result<(), PersistenceError> {
        Ok(())
    }
}

impl Persistence for MemoryLog {
    fn open_writer(
        &self,
        _worker: usize,
        _schema: &Schema,
    ) -> Result<Box<dyn LogWriter>, PersistenceError> {
        Ok(Box::new(MemoryWriter { log: self.clone() }))
    }

    fn replay(
        &self,
        _schema: &Schema,
        visit: &mut dyn FnMut(&[u8]) -> Result<(), PersistenceError>,
    ) -> Result<ReplayReport, PersistenceError> {
        // Take the records as they are now, so a writer appending meanwhile is not replayed.
        let records = self.lock().clone();
        for record in &records {
            visit(record)?;
        }
        Ok(ReplayReport {
            records: records.len() as u64,
            torn_tails: 0,
        })
    }
}
