//! The folder thread: merges sealed batches, publishes snapshots, advances the watermark and
//! announces closed and revised periods.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use accreta::{BucketLevel, Retention, RollupEngine, RollupSnapshot, Schema};
use arc_swap::ArcSwap;
use chrono::{DateTime, Utc};

use crate::clock::Clock;
use crate::guard::Guard;
use crate::period::{CloseReason, Period, PeriodUpdate};
use crate::worker::{Sealed, ToFolder};

/// Stored in the watermark atomic while no watermark exists.
pub(crate) const NO_WATERMARK: i64 = i64::MIN;

/// Past this many calendar periods between two watermarks, scan existing buckets instead of
/// probing every period, so one far-future timestamp cannot stall the folder.
const SCAN_THRESHOLD: i64 = 50_000;

#[derive(Default)]
pub(crate) struct FolderCounters {
    pub folded: AtomicU64,
    pub apply_errors: AtomicU64,
    pub closed: AtomicU64,
    pub revised: AtomicU64,
    pub groups: AtomicU64,
    pub shed_tier: AtomicU64,
    pub sheds: AtomicU64,
    pub pressure: AtomicBool,
}

/// Registered subscribers. The folder clones the list before sending, so a slow subscriber never
/// holds the lock that `subscribe` needs.
#[derive(Default)]
pub(crate) struct Subscribers {
    next_id: AtomicU64,
    list: Mutex<Vec<(u64, SyncSender<PeriodUpdate>)>>,
}

impl Subscribers {
    fn lock(&self) -> MutexGuard<'_, Vec<(u64, SyncSender<PeriodUpdate>)>> {
        self.list.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn add(&self, tx: SyncSender<PeriodUpdate>) {
        let id = self.next_id.fetch_add(1, Relaxed);
        self.lock().push((id, tx));
    }

    fn deliver(&self, update: &PeriodUpdate) {
        let targets = self.lock().clone();
        let mut gone = Vec::new();
        for (id, tx) in &targets {
            if tx.send(update.clone()).is_err() {
                gone.push(*id);
            }
        }
        if !gone.is_empty() {
            self.lock().retain(|(id, _)| !gone.contains(id));
        }
    }
}

pub(crate) struct FolderConfig {
    pub schema: Schema,
    pub retention: Retention,
    pub publish_interval: Duration,
    pub workers: usize,
    pub close_levels: Vec<BucketLevel>,
    pub allowed_lateness: chrono::Duration,
    pub idle_timeout: Option<Duration>,
    pub close_on_shutdown: bool,
    pub clock: Arc<dyn Clock>,
    pub max_groups: Option<usize>,
    pub shed_tiers: Vec<Retention>,
    pub governor_interval: Duration,
    pub guard: Option<Arc<Guard>>,
}

/// The budget counts as met again once usage falls to this fraction of it, so the governor does
/// not flap around the limit.
const RESTORE_NUM: usize = 4;
const RESTORE_DEN: usize = 5;

pub(crate) struct FolderShared {
    /// While the log is being replayed the folder publishes snapshots but announces nothing and
    /// leaves the watermark alone; the flush that ends recovery announces everything at once.
    pub recovering: Arc<AtomicBool>,
    pub snapshot: Arc<ArcSwap<RollupSnapshot>>,
    pub counters: Arc<FolderCounters>,
    pub subscribers: Arc<Subscribers>,
    pub watermark: Arc<AtomicI64>,
}

struct Folder {
    cfg: FolderConfig,
    shared: FolderShared,
    rollup: RollupEngine,
    unpublished: bool,
    /// Newest event time each worker has reported.
    progress: Vec<Option<DateTime<Utc>>>,
    /// When each worker last reported data (or, before its first report, when the folder began).
    last_seen: Vec<Instant>,
    /// The watermark up to which periods have been announced as closed.
    closed_through: Option<DateTime<Utc>>,
    /// Finest-level period starts touched by batches applied since the last tick.
    pending_touched: BTreeSet<DateTime<Utc>>,
    /// How many shed tiers are in force; 0 is the base retention.
    tier: usize,
    under_pressure: bool,
    last_governed: Instant,
}

pub(crate) fn folder_loop(cfg: FolderConfig, shared: FolderShared, rx: Receiver<ToFolder>) {
    let started = cfg.clock.now();
    let mut folder = Folder {
        rollup: RollupEngine::merging_with_retention(cfg.schema.clone(), cfg.retention),
        unpublished: false,
        progress: vec![None; cfg.workers],
        last_seen: vec![started; cfg.workers],
        closed_through: None,
        pending_touched: BTreeSet::new(),
        tier: 0,
        under_pressure: false,
        last_governed: Instant::now(),
        cfg,
        shared,
    };
    let mut last_tick = Instant::now();
    loop {
        let wait = folder
            .cfg
            .publish_interval
            .saturating_sub(last_tick.elapsed());
        match rx.recv_timeout(wait) {
            Ok(ToFolder::Sealed(sealed)) => folder.on_sealed(sealed),
            Ok(ToFolder::Barrier(barrier)) => {
                // The last worker's barrier arrives after every batch sealed before the flush,
                // so a tick now publishes all of it and announces whatever it closes.
                if barrier.arrive() {
                    folder.tick();
                    last_tick = Instant::now();
                    barrier.complete();
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }
        if last_tick.elapsed() >= folder.cfg.publish_interval {
            folder.tick();
            last_tick = Instant::now();
        }
    }
    folder.finish();
}

impl Folder {
    fn on_sealed(&mut self, sealed: Sealed) {
        match self.rollup.apply(sealed.batch) {
            Ok(_) => {
                self.shared.counters.folded.fetch_add(1, Relaxed);
                self.unpublished = true;
                let slot = &mut self.progress[sealed.worker];
                if slot.is_none_or(|p| sealed.progress > p) {
                    *slot = Some(sealed.progress);
                }
                self.last_seen[sealed.worker] = self.cfg.clock.now();
                self.pending_touched.extend(sealed.touched);
            }
            Err(_) => {
                self.shared.counters.apply_errors.fetch_add(1, Relaxed);
            }
        }
    }

    /// The watermark the workers' progress supports right now, if any.
    ///
    /// It is the slowest active worker's newest event time, minus the allowed lateness. A worker
    /// that has not reported yet holds the watermark back, unless it has been quiet for longer
    /// than the idle timeout, in which case it is left out.
    fn candidate_watermark(&self, now: Instant) -> Option<DateTime<Utc>> {
        let mut slowest: Option<DateTime<Utc>> = None;
        for (progress, seen) in self.progress.iter().zip(&self.last_seen) {
            if let Some(idle) = self.cfg.idle_timeout
                && now.saturating_duration_since(*seen) > idle
            {
                continue;
            }
            let progress = (*progress)?;
            slowest = Some(slowest.map_or(progress, |s| s.min(progress)));
        }
        slowest.map(|s| s - self.cfg.allowed_lateness)
    }

    fn tick(&mut self) {
        if self.unpublished {
            self.rollup.prune();
            self.shared.snapshot.store(Arc::new(self.rollup.snapshot()));
            self.unpublished = false;
        }
        self.govern();
        if self.shared.recovering.load(Relaxed) {
            return;
        }
        let snapshot = self.shared.snapshot.load_full();

        let old = self.closed_through;
        let new = match (old, self.candidate_watermark(self.cfg.clock.now())) {
            (Some(o), Some(c)) => Some(o.max(c)),
            (None, c) => c,
            (o, None) => o,
        };

        // Data that landed in a period closed at an earlier tick is a revision. Judge it against
        // the old watermark, before it moves.
        let mut revised = BTreeSet::new();
        if let Some(old) = old {
            for &touched in &self.pending_touched {
                for &level in &self.cfg.close_levels {
                    let start = level.truncate(touched);
                    if level.bucket_end(start) <= old {
                        revised.insert(Period { level, start });
                    }
                }
            }
        }
        self.pending_touched.clear();

        let mut closed = Vec::new();
        if let Some(new) = new
            && old != Some(new)
        {
            for &level in &self.cfg.close_levels {
                closed.extend(newly_closed(&snapshot, level, old, new));
            }
        }
        self.closed_through = new;
        self.shared
            .watermark
            .store(new.map_or(NO_WATERMARK, |w| w.timestamp_millis()), Relaxed);

        if !closed.is_empty() || !revised.is_empty() {
            self.announce(PeriodUpdate {
                snapshot,
                watermark: new,
                reason: CloseReason::Watermark,
                closed,
                revised: revised.into_iter().collect(),
            });
        }
    }

    /// Keep the published history within `max_groups`.
    ///
    /// Memory follows the number of group entries across all buckets. When the budget is
    /// exceeded the governor first sheds *resolution*: it moves to the next configured retention
    /// tier, which drops the oldest fine-grained buckets while the coarser levels keep the
    /// totals. If every tier is in force and the budget is still exceeded, it freezes the set of
    /// dimension values, so the number of groups can stop growing. Once usage falls back under
    /// 80 % of the budget it lifts the freeze, then steps back down the tiers one per interval.
    ///
    /// Stepping back down is deliberate: shedding itself brings usage under the budget, and
    /// restoring the wider windows lets the history grow again until it fits, so the runtime
    /// keeps as much detail as the budget allows. Windows are measured in time, so the cycle is
    /// as slow as the windows are long.
    fn govern(&mut self) {
        let Some(max) = self.cfg.max_groups else {
            return;
        };
        if self.last_governed.elapsed() < self.cfg.governor_interval {
            return;
        }
        self.last_governed = Instant::now();

        let mut groups = count_groups(&self.shared.snapshot.load());
        while groups > max && self.tier < self.cfg.shed_tiers.len() {
            self.tier += 1;
            self.shared.counters.sheds.fetch_add(1, Relaxed);
            self.rollup
                .set_retention(self.cfg.shed_tiers[self.tier - 1]);
            self.rollup.prune();
            self.shared.snapshot.store(Arc::new(self.rollup.snapshot()));
            groups = count_groups(&self.shared.snapshot.load());
        }

        if groups > max {
            self.under_pressure = true;
        } else if groups * RESTORE_DEN <= max * RESTORE_NUM {
            if self.under_pressure {
                self.under_pressure = false;
            } else if self.tier > 0 {
                self.tier -= 1;
                let retention = match self.tier {
                    0 => self.cfg.retention,
                    n => self.cfg.shed_tiers[n - 1],
                };
                self.rollup.set_retention(retention);
            }
        }
        if let Some(guard) = &self.cfg.guard {
            guard.set_pressure(self.under_pressure);
        }
        let counters = &self.shared.counters;
        counters.groups.store(groups as u64, Relaxed);
        counters.shed_tier.store(self.tier as u64, Relaxed);
        counters.pressure.store(self.under_pressure, Relaxed);
    }

    fn announce(&self, update: PeriodUpdate) {
        let counters = &self.shared.counters;
        counters
            .closed
            .fetch_add(update.closed.len() as u64, Relaxed);
        counters
            .revised
            .fetch_add(update.revised.len() as u64, Relaxed);
        self.shared.subscribers.deliver(&update);
    }

    /// Everything has been applied: publish it and, if configured, close what is still open.
    fn finish(&mut self) {
        self.tick();
        if !self.cfg.close_on_shutdown {
            return;
        }
        let snapshot = self.shared.snapshot.load_full();
        let mut closed = Vec::new();
        for &level in &self.cfg.close_levels {
            for bucket in snapshot.buckets(level) {
                let start = bucket.start();
                if self
                    .closed_through
                    .is_none_or(|c| level.bucket_end(start) > c)
                {
                    closed.push(Period { level, start });
                }
            }
        }
        if !closed.is_empty() {
            self.announce(PeriodUpdate {
                snapshot,
                watermark: self.closed_through,
                reason: CloseReason::EndOfInput,
                closed,
                revised: Vec::new(),
            });
        }
    }
}

/// Group entries across every bucket of every level.
fn count_groups(snapshot: &RollupSnapshot) -> usize {
    BucketLevel::ALL
        .iter()
        .map(|&level| {
            snapshot
                .buckets(level)
                .map(|b| b.group_count())
                .sum::<usize>()
        })
        .sum()
}

/// Periods at `level` that hold data and whose end lies in `(old, new]`.
fn newly_closed(
    snapshot: &RollupSnapshot,
    level: BucketLevel,
    old: Option<DateTime<Utc>>,
    new: DateTime<Utc>,
) -> Vec<Period> {
    let first = match old {
        Some(old) => level.truncate(old),
        None => match snapshot.buckets(level).next() {
            Some(bucket) => bucket.start(),
            None => return Vec::new(),
        },
    };
    let shortest_secs: i64 = match level {
        BucketLevel::Second => 1,
        BucketLevel::Minute => 60,
        BucketLevel::Hour => 3_600,
        BucketLevel::Day => 86_400,
        BucketLevel::Week => 604_800,
        BucketLevel::Month => 28 * 86_400,
        BucketLevel::Year => 365 * 86_400,
    };
    let mut out = Vec::new();
    if (new - first).num_seconds() / shortest_secs > SCAN_THRESHOLD {
        for bucket in snapshot.buckets(level) {
            let start = bucket.start();
            if start >= first && level.bucket_end(start) <= new {
                out.push(Period { level, start });
            }
        }
        return out;
    }
    let mut start = first;
    loop {
        let end = level.bucket_end(start);
        if end > new {
            return out;
        }
        if snapshot.bucket(level, start).is_some() {
            out.push(Period { level, start });
        }
        start = end;
    }
}
