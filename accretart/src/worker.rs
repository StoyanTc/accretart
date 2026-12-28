//! Worker threads: each owns one [`Engine`] and never shares mutable state.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender};
use std::time::{Duration, Instant};

use accreta::{BucketLevel, Engine, IngestOutcome, SealedBatch};
use chrono::{DateTime, Utc};

use crate::barrier::Barrier;
use crate::batch::Batch;
use crate::clock::Clock;
use crate::guard::{Check, LocalGuard};

pub(crate) enum Msg {
    Batch(Batch),
    /// Seal everything ingested so far and pass the barrier on to the folder.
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
}

/// The checks a sample passes before it reaches the engine.
pub(crate) struct Admission {
    pub guard: Option<LocalGuard>,
    pub clock: Arc<dyn Clock>,
    pub max_future_skew: Option<chrono::Duration>,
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

fn ingest_batch(
    engine: &mut Engine,
    tracker: &mut Tracker,
    counters: &WorkerCounters,
    admission: &mut Admission,
    batch: Batch,
) -> usize {
    // One clock reading per batch keeps the future-skew check to a comparison per sample.
    let future_limit = admission
        .max_future_skew
        .and_then(|skew| admission.clock.utc_now().checked_add_signed(skew));
    let mut ingested = 0;
    for mut o in batch.samples {
        let ts = o.timestamp;
        if future_limit.is_some_and(|limit| ts > limit) {
            counters.future_rejected.fetch_add(1, Relaxed);
            continue;
        }
        if let Some(guard) = admission.guard.as_mut() {
            match guard.check(&mut o.dimensions) {
                Check::Pass => {}
                Check::Overflowed => {
                    counters.cardinality_overflowed.fetch_add(1, Relaxed);
                }
                Check::Rejected => {
                    counters.cardinality_rejected.fetch_add(1, Relaxed);
                    continue;
                }
            }
        }
        match engine.ingest_with_outcome(ts, o.measures, o.dimensions.iter()) {
            Ok(IngestOutcome::Dropped) => {}
            Ok(_) => {
                ingested += 1;
                tracker.observe(ts);
            }
            Err(_) => {
                counters.malformed.fetch_add(1, Relaxed);
            }
        }
    }
    ingested
}

fn seal_and_send(
    index: usize,
    engine: &mut Engine,
    tracker: &mut Tracker,
    pending: &mut usize,
    tx: &SyncSender<ToFolder>,
    counters: &WorkerCounters,
) -> bool {
    let stats = engine.stats();
    counters.applied.store(stats.applied, Relaxed);
    counters.late_folded.store(stats.late_folded, Relaxed);
    counters.expired.store(stats.dropped, Relaxed);
    if *pending == 0 {
        return true;
    }
    // Every sealed batch must reach the folder: sequence numbers have to stay consecutive.
    let batch = engine.seal();
    *pending = 0;
    engine.prune();
    counters.sealed.fetch_add(1, Relaxed);
    let Some(progress) = tracker.progress else {
        return true;
    };
    let sealed = Sealed {
        worker: index,
        batch,
        progress,
        touched: tracker.take_touched(),
    };
    tx.send(ToFolder::Sealed(sealed)).is_ok()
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
}

pub(crate) fn worker_loop(setup: WorkerSetup) {
    let WorkerSetup {
        index,
        mut engine,
        rx,
        tx,
        counters,
        seal_interval,
        touch_level,
        mut admission,
    } = setup;
    let mut tracker = Tracker::new(touch_level);
    let mut pending = 0usize;
    let mut last_seal = Instant::now();
    loop {
        let wait = seal_interval.saturating_sub(last_seal.elapsed());
        match rx.recv_timeout(wait) {
            Ok(Msg::Batch(batch)) => {
                pending +=
                    ingest_batch(&mut engine, &mut tracker, &counters, &mut admission, batch);
            }
            Ok(Msg::Flush(barrier)) => {
                if !seal_and_send(
                    index,
                    &mut engine,
                    &mut tracker,
                    &mut pending,
                    &tx,
                    &counters,
                ) {
                    return;
                }
                last_seal = Instant::now();
                if tx.send(ToFolder::Barrier(barrier)).is_err() {
                    return;
                }
            }
            Ok(Msg::Stop) => {
                // Flushing and shutting down exclude each other, but answer a barrier that is
                // still queued rather than leave its caller waiting.
                let mut barriers = Vec::new();
                while let Ok(msg) = rx.try_recv() {
                    match msg {
                        Msg::Batch(batch) => {
                            pending += ingest_batch(
                                &mut engine,
                                &mut tracker,
                                &counters,
                                &mut admission,
                                batch,
                            );
                        }
                        Msg::Flush(barrier) => barriers.push(barrier),
                        Msg::Stop => {}
                    }
                }
                seal_and_send(
                    index,
                    &mut engine,
                    &mut tracker,
                    &mut pending,
                    &tx,
                    &counters,
                );
                for barrier in barriers {
                    let _ = tx.send(ToFolder::Barrier(barrier));
                }
                return;
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }
        if last_seal.elapsed() >= seal_interval {
            if !seal_and_send(
                index,
                &mut engine,
                &mut tracker,
                &mut pending,
                &tx,
                &counters,
            ) {
                return;
            }
            last_seal = Instant::now();
        }
    }
    seal_and_send(
        index,
        &mut engine,
        &mut tracker,
        &mut pending,
        &tx,
        &counters,
    );
}
