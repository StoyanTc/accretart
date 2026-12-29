//! Worker threads: each owns one [`Engine`] and never shares mutable state.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender};
use std::time::{Duration, Instant};

use accreta::{BucketLevel, Engine, IngestOutcome, SealedBatch};
use chrono::{DateTime, Utc};

use crate::barrier::Barrier;
use crate::batch::{Batch, Observation};
use crate::clock::Clock;
use crate::guard::{Check, LocalGuard};
use crate::persistence::{LogWriter, encode_record};

pub(crate) enum Msg {
    Batch(Batch),
    /// A batch replayed from the log at startup: folded like any other, but not logged again and
    /// not subject to the future-skew check.
    Recover(Batch),
    /// Seal everything ingested so far, sync the log, and pass the barrier on to the folder.
    Flush(Arc<Barrier>),
    Stop,
}

/// What a worker sends the folder, in order.
pub(crate) enum ToFolder {
    Sealed(Sealed),
    /// Everything this worker sealed before this point has been sent.
    Barrier(Arc<Barrier>),
}

/// What a worker hands to the folder: its sealed contributions plus the event-time facts the
/// folder needs for watermarks and revisions.
pub(crate) struct Sealed {
    pub worker: usize,
    pub batch: SealedBatch,
    /// The newest event time this worker has ingested so far.
    pub progress: DateTime<Utc>,
    /// Starts, at the finest close level, of every period this batch touched.
    pub touched: Vec<DateTime<Utc>>,
}

#[derive(Default)]
pub(crate) struct WorkerCounters {
    pub applied: AtomicU64,
    pub late_folded: AtomicU64,
    pub expired: AtomicU64,
    pub malformed: AtomicU64,
    pub sealed: AtomicU64,
    pub future_rejected: AtomicU64,
    pub cardinality_rejected: AtomicU64,
    pub cardinality_overflowed: AtomicU64,
    pub persisted_records: AtomicU64,
    pub persisted_samples: AtomicU64,
    pub persistence_errors: AtomicU64,
}

/// The checks a sample passes before it reaches the engine.
pub(crate) struct Admission {
    pub guard: Option<LocalGuard>,
    pub clock: Arc<dyn Clock>,
    pub max_future_skew: Option<chrono::Duration>,
}

impl Admission {
    /// The latest timestamp that is not too far ahead of the wall clock, if the check is on.
    fn future_limit(&self) -> Option<DateTime<Utc>> {
        self.max_future_skew
            .and_then(|skew| self.clock.utc_now().checked_add_signed(skew))
    }
}

/// Tracks event-time progress and which periods the pending contributions touch.
pub(crate) struct Tracker {
    level: Option<BucketLevel>,
    progress: Option<DateTime<Utc>>,
    touched: BTreeSet<DateTime<Utc>>,
    /// The period of the last sample, so runs of samples in one period cost one comparison.
    window: Option<(DateTime<Utc>, DateTime<Utc>)>,
}

impl Tracker {
    pub(crate) fn new(level: Option<BucketLevel>) -> Self {
        Self {
            level,
            progress: None,
            touched: BTreeSet::new(),
            window: None,
        }
    }

    pub(crate) fn observe(&mut self, ts: DateTime<Utc>) {
        if self.progress.is_none_or(|p| ts > p) {
            self.progress = Some(ts);
        }
        let Some(level) = self.level else { return };
        if matches!(self.window, Some((start, end)) if ts >= start && ts < end) {
            return;
        }
        let start = level.truncate(ts);
        self.touched.insert(start);
        self.window = Some((start, level.bucket_end(start)));
    }

    fn take_touched(&mut self) -> Vec<DateTime<Utc>> {
        // Forget the cached window too, or a sample in the same period after a seal would not
        // be recorded in the next batch.
        self.window = None;
        std::mem::take(&mut self.touched).into_iter().collect()
    }
}

/// Everything a worker thread needs, bundled so the thread entry point takes one argument.
pub(crate) struct WorkerSetup {
    pub index: usize,
    pub engine: Engine,
    pub rx: Receiver<Msg>,
    pub tx: SyncSender<ToFolder>,
    pub counters: Arc<WorkerCounters>,
    pub seal_interval: Duration,
    pub touch_level: Option<BucketLevel>,
    pub admission: Admission,
    pub log: Option<Box<dyn LogWriter>>,
}

struct Worker {
    index: usize,
    engine: Engine,
    tracker: Tracker,
    counters: Arc<WorkerCounters>,
    admission: Admission,
    log: Option<Box<dyn LogWriter>>,
    /// Scratch space for encoding a record, reused between batches.
    buffer: Vec<u8>,
    /// Observations ingested since the last seal.
    pending: usize,
    /// The first log failure since the last flush, reported to whoever flushes next.
    log_error: Option<String>,
}

/// Apply the future-skew and value-limit checks. `false` means the sample was refused.
fn admit(
    admission: &mut Admission,
    counters: &WorkerCounters,
    o: &mut Observation,
    future_limit: Option<DateTime<Utc>>,
) -> bool {
    if future_limit.is_some_and(|limit| o.timestamp > limit) {
        counters.future_rejected.fetch_add(1, Relaxed);
        return false;
    }
    if let Some(guard) = admission.guard.as_mut() {
        match guard.check(&mut o.dimensions) {
            Check::Pass => {}
            Check::Overflowed => {
                counters.cardinality_overflowed.fetch_add(1, Relaxed);
            }
            Check::Rejected => {
                counters.cardinality_rejected.fetch_add(1, Relaxed);
                return false;
            }
        }
    }
    true
}

impl Worker {
    /// Ingest a batch. A `live` batch is logged (when a log is configured) between admission and
    /// ingestion, so the log holds exactly what the state is built from. A recovered batch comes
    /// from the log and is not logged again.
    fn handle(&mut self, batch: Batch, live: bool) {
        let future_limit = if live {
            self.admission.future_limit()
        } else {
            None
        };
        if live && self.log.is_some() {
            let mut kept = Vec::with_capacity(batch.samples.len());
            for mut o in batch.samples {
                if admit(&mut self.admission, &self.counters, &mut o, future_limit) {
                    kept.push(o);
                }
            }
            self.append(&kept);
            for o in kept {
                self.ingest(o);
            }
        } else {
            for mut o in batch.samples {
                if admit(&mut self.admission, &self.counters, &mut o, future_limit) {
                    self.ingest(o);
                }
            }
        }
    }

    fn ingest(&mut self, o: Observation) {
        let ts = o.timestamp;
        match self
            .engine
            .ingest_with_outcome(ts, o.measures, o.dimensions.iter())
        {
            Ok(IngestOutcome::Dropped) => {}
            Ok(_) => {
                self.pending += 1;
                self.tracker.observe(ts);
            }
            Err(_) => {
                self.counters.malformed.fetch_add(1, Relaxed);
            }
        }
    }

    /// Write one record to the log. A failure is counted and remembered, but ingestion goes on:
    /// the log is a safety net, and losing it should not stop the data.
    fn append(&mut self, kept: &[Observation]) {
        if kept.is_empty() {
            return;
        }
        let Some(log) = self.log.as_mut() else { return };
        let result = encode_record(kept, &mut self.buffer).and_then(|()| log.append(&self.buffer));
        match result {
            Ok(()) => {
                self.counters.persisted_records.fetch_add(1, Relaxed);
                self.counters
                    .persisted_samples
                    .fetch_add(kept.len() as u64, Relaxed);
            }
            Err(e) => {
                self.counters.persistence_errors.fetch_add(1, Relaxed);
                self.log_error.get_or_insert_with(|| e.to_string());
            }
        }
    }

    /// Sync the log and return the first problem since the last time this was asked.
    fn sync_log(&mut self) -> Option<String> {
        let mut problem = self.log_error.take();
        if let Some(log) = self.log.as_mut()
            && let Err(e) = log.sync()
        {
            self.counters.persistence_errors.fetch_add(1, Relaxed);
            problem.get_or_insert_with(|| e.to_string());
        }
        problem
    }

    fn seal_and_send(&mut self, tx: &SyncSender<ToFolder>) -> bool {
        let stats = self.engine.stats();
        self.counters.applied.store(stats.applied, Relaxed);
        self.counters.late_folded.store(stats.late_folded, Relaxed);
        self.counters.expired.store(stats.dropped, Relaxed);
        if self.pending == 0 {
            return true;
        }
        // Every sealed batch must reach the folder: sequence numbers have to stay consecutive.
        let batch = self.engine.seal();
        self.pending = 0;
        self.engine.prune();
        self.counters.sealed.fetch_add(1, Relaxed);
        let Some(progress) = self.tracker.progress else {
            return true;
        };
        let sealed = Sealed {
            worker: self.index,
            batch,
            progress,
            touched: self.tracker.take_touched(),
        };
        tx.send(ToFolder::Sealed(sealed)).is_ok()
    }

    /// Seal, make the log durable, and pass `barrier` to the folder, marking it failed if the log
    /// could not be written or synced.
    fn answer_flush(&mut self, tx: &SyncSender<ToFolder>, barrier: Arc<Barrier>) -> bool {
        if !self.seal_and_send(tx) {
            return false;
        }
        if let Some(problem) = self.sync_log() {
            barrier.fail(problem);
        }
        tx.send(ToFolder::Barrier(barrier)).is_ok()
    }
}

pub(crate) fn worker_loop(setup: WorkerSetup) {
    let WorkerSetup {
        index,
        engine,
        rx,
        tx,
        counters,
        seal_interval,
        touch_level,
        admission,
        log,
    } = setup;
    let mut worker = Worker {
        index,
        engine,
        tracker: Tracker::new(touch_level),
        counters,
        admission,
        log,
        buffer: Vec::new(),
        pending: 0,
        log_error: None,
    };
    let mut last_seal = Instant::now();
    loop {
        let wait = seal_interval.saturating_sub(last_seal.elapsed());
        match rx.recv_timeout(wait) {
            Ok(Msg::Batch(batch)) => worker.handle(batch, true),
            Ok(Msg::Recover(batch)) => worker.handle(batch, false),
            Ok(Msg::Flush(barrier)) => {
                if !worker.answer_flush(&tx, barrier) {
                    return;
                }
                last_seal = Instant::now();
            }
            Ok(Msg::Stop) => {
                // Flushing and shutting down exclude each other, but answer a barrier that is
                // still queued rather than leave its caller waiting.
                let mut barriers = Vec::new();
                while let Ok(msg) = rx.try_recv() {
                    match msg {
                        Msg::Batch(batch) => worker.handle(batch, true),
                        Msg::Recover(batch) => worker.handle(batch, false),
                        Msg::Flush(barrier) => barriers.push(barrier),
                        Msg::Stop => {}
                    }
                }
                worker.seal_and_send(&tx);
                // Shutdown is a durability point too.
                let problem = worker.sync_log();
                for barrier in barriers {
                    if let Some(problem) = &problem {
                        barrier.fail(problem.clone());
                    }
                    let _ = tx.send(ToFolder::Barrier(barrier));
                }
                return;
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => {
                worker.seal_and_send(&tx);
                worker.sync_log();
                return;
            }
        }
        if last_seal.elapsed() >= seal_interval {
            if !worker.seal_and_send(&tx) {
                return;
            }
            last_seal = Instant::now();
        }
    }
}
