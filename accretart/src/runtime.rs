//! The runtime: producer handles, builder, and thread orchestration.

use std::sync::Arc;
use std::sync::atomic::{
    AtomicBool, AtomicI64, AtomicU64,
    Ordering::{Acquire, Relaxed, Release},
};
use std::sync::mpsc::{self, TrySendError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use accreta::{BucketLevel, DimensionId, Engine, Retention, RollupEngine, RollupSnapshot, Schema};
use arc_swap::ArcSwap;
use chrono::{DateTime, Utc};

use crate::barrier::Barrier;
use crate::batch::Batch;
use crate::clock::Clock;
use crate::config::{Config, OverloadPolicy};
use crate::error::{BuildError, FlushError, SubmitError};
use crate::folder::{
    FolderConfig, FolderCounters, FolderShared, NO_WATERMARK, Subscribers, folder_loop,
};
use crate::guard::{CardinalityPolicy, Guard, LocalGuard};
use crate::partition::{Granularity, Partitioner, RoundRobin};
use crate::period::{PeriodUpdate, Subscription};
use crate::persistence::{LogWriter, Persistence, PersistenceError, decode_record};
use crate::stats::{RuntimeStats, WorkerStats};
use crate::worker::{Admission, Msg, ToFolder, WorkerCounters, WorkerSetup, worker_loop};

#[derive(Default)]
struct SubmitCounters {
    batches: AtomicU64,
    samples: AtomicU64,
    rejected_batches: AtomicU64,
    rejected_samples: AtomicU64,
    dropped_samples: AtomicU64,
}

#[derive(Default)]
struct RecoveryCounters {
    batches: AtomicU64,
    samples: AtomicU64,
    torn_tails: AtomicU64,
}

struct Shared {
    senders: Vec<mpsc::SyncSender<Msg>>,
    partitioner: Box<dyn Partitioner>,
    overload: OverloadPolicy,
    closed: AtomicBool,
    submit: SubmitCounters,
    workers: Vec<Arc<WorkerCounters>>,
    folder: Arc<FolderCounters>,
    recovery: RecoveryCounters,
}

impl Shared {
    fn stats(&self) -> RuntimeStats {
        let mut s = RuntimeStats {
            submitted_batches: self.submit.batches.load(Relaxed),
            submitted_samples: self.submit.samples.load(Relaxed),
            rejected_batches: self.submit.rejected_batches.load(Relaxed),
            rejected_samples: self.submit.rejected_samples.load(Relaxed),
            dropped_samples: self.submit.dropped_samples.load(Relaxed),
            batches_folded: self.folder.folded.load(Relaxed),
            apply_errors: self.folder.apply_errors.load(Relaxed),
            periods_closed: self.folder.closed.load(Relaxed),
            periods_revised: self.folder.revised.load(Relaxed),
            groups: self.folder.groups.load(Relaxed),
            shed_tier: self.folder.shed_tier.load(Relaxed),
            sheds: self.folder.sheds.load(Relaxed),
            under_pressure: self.folder.pressure.load(Relaxed),
            recovered_batches: self.recovery.batches.load(Relaxed),
            recovered_samples: self.recovery.samples.load(Relaxed),
            recovered_torn_tails: self.recovery.torn_tails.load(Relaxed),
            ..RuntimeStats::default()
        };
        for w in &self.workers {
            s.applied += w.applied.load(Relaxed);
            s.late_folded += w.late_folded.load(Relaxed);
            s.expired += w.expired.load(Relaxed);
            s.malformed += w.malformed.load(Relaxed);
            s.batches_sealed += w.sealed.load(Relaxed);
            s.future_rejected += w.future_rejected.load(Relaxed);
            s.cardinality_rejected += w.cardinality_rejected.load(Relaxed);
            s.cardinality_overflowed += w.cardinality_overflowed.load(Relaxed);
            s.persisted_records += w.persisted_records.load(Relaxed);
            s.persisted_samples += w.persisted_samples.load(Relaxed);
            s.persistence_errors += w.persistence_errors.load(Relaxed);
        }
        s
    }
}

/// A cheap, cloneable, thread-safe handle for submitting data.
#[derive(Clone)]
pub struct Producer {
    shared: Arc<Shared>,
}

fn take_batch(msg: Msg) -> Batch {
    match msg {
        Msg::Batch(b) | Msg::Recover(b) => b,
        Msg::Flush(_) | Msg::Stop => Batch::new(),
    }
}

impl Producer {
    /// Submit a batch.
    ///
    /// With the default [`RoundRobin`] partitioner the whole batch goes to one worker. With a
    /// sample-level partitioner such as [`KeySharded`](crate::KeySharded) the batch is split and
    /// each part goes to its own worker; the parts are queued independently, so a submit can be
    /// *partly* accepted.
    ///
    /// What happens when a worker's queue is full depends on the [`OverloadPolicy`]. Under
    /// `Reject` the error carries back exactly the observations that were refused; the rest were
    /// accepted and must not be sent again. Batches submitted while the runtime is shutting down
    /// may be refused with [`SubmitError::ShutDown`]; stop producers before calling
    /// [`Runtime::shutdown`] if every accepted batch must be accounted for.
    pub fn submit(&self, batch: Batch) -> Result<(), SubmitError> {
        let s = &*self.shared;
        if s.closed.load(Acquire) {
            return Err(SubmitError::ShutDown(batch));
        }
        if batch.is_empty() {
            return Ok(());
        }
        let workers = s.senders.len();
        if workers > 1 && s.partitioner.granularity() == Granularity::Sample {
            return self.submit_sharded(batch, workers);
        }
        let index = s.partitioner.select(workers) % workers;
        self.dispatch(index, batch)
    }

    /// Queue a batch replayed from the log. It blocks rather than refusing, is not logged again,
    /// and returns `false` only if a worker has stopped.
    fn submit_recovered(&self, batch: Batch) -> bool {
        let s = &*self.shared;
        let workers = s.senders.len();
        let parts: Vec<(usize, Batch)> =
            if workers > 1 && s.partitioner.granularity() == Granularity::Sample {
                let mut parts: Vec<Batch> = (0..workers).map(|_| Batch::new()).collect();
                for observation in batch.samples {
                    let index = s.partitioner.shard(&observation, workers) % workers;
                    parts[index].samples.push(observation);
                }
                parts
                    .into_iter()
                    .enumerate()
                    .filter(|(_, part)| !part.is_empty())
                    .collect()
            } else {
                vec![(s.partitioner.select(workers) % workers, batch)]
            };
        parts
            .into_iter()
            .all(|(index, part)| s.senders[index].send(Msg::Recover(part)).is_ok())
    }

    fn submit_sharded(&self, batch: Batch, workers: usize) -> Result<(), SubmitError> {
        let s = &*self.shared;
        let mut parts: Vec<Batch> = (0..workers).map(|_| Batch::new()).collect();
        for observation in batch.samples {
            let index = s.partitioner.shard(&observation, workers) % workers;
            parts[index].samples.push(observation);
        }
        let mut refused = Batch::new();
        let mut stopped = Batch::new();
        for (index, part) in parts.into_iter().enumerate() {
            if part.is_empty() {
                continue;
            }
            match self.dispatch(index, part) {
                Ok(()) => {}
                Err(SubmitError::Full(b)) => refused.samples.extend(b.samples),
                Err(SubmitError::ShutDown(b)) => stopped.samples.extend(b.samples),
            }
        }
        if !stopped.is_empty() {
            stopped.samples.extend(refused.samples);
            return Err(SubmitError::ShutDown(stopped));
        }
        if !refused.is_empty() {
            return Err(SubmitError::Full(refused));
        }
        Ok(())
    }

    /// Queue one batch on one worker, applying the overload policy.
    fn dispatch(&self, index: usize, batch: Batch) -> Result<(), SubmitError> {
        let s = &*self.shared;
        let samples = batch.len() as u64;
        let tx = &s.senders[index];
        match s.overload {
            OverloadPolicy::Block => {
                if let Err(e) = tx.send(Msg::Batch(batch)) {
                    return Err(SubmitError::ShutDown(take_batch(e.0)));
                }
            }
            OverloadPolicy::Reject => match tx.try_send(Msg::Batch(batch)) {
                Ok(()) => {}
                Err(TrySendError::Full(m)) => {
                    s.submit.rejected_batches.fetch_add(1, Relaxed);
                    s.submit.rejected_samples.fetch_add(samples, Relaxed);
                    return Err(SubmitError::Full(take_batch(m)));
                }
                Err(TrySendError::Disconnected(m)) => {
                    return Err(SubmitError::ShutDown(take_batch(m)));
                }
            },
            OverloadPolicy::DropNewest => match tx.try_send(Msg::Batch(batch)) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => {
                    s.submit.dropped_samples.fetch_add(samples, Relaxed);
                    return Ok(());
                }
                Err(TrySendError::Disconnected(m)) => {
                    return Err(SubmitError::ShutDown(take_batch(m)));
                }
            },
        }
        s.submit.batches.fetch_add(1, Relaxed);
        s.submit.samples.fetch_add(samples, Relaxed);
        Ok(())
    }
}

/// Configures and starts a [`Runtime`].
pub struct RuntimeBuilder {
    schema: Schema,
    config: Config,
    partitioner: Option<Box<dyn Partitioner>>,
    persistence: Option<Arc<dyn Persistence>>,
    pre_subscribers: Vec<mpsc::SyncSender<PeriodUpdate>>,
}

impl RuntimeBuilder {
    /// Number of worker threads, each owning its own accreta [`Engine`]. Defaults to the number
    /// of available CPUs.
    pub fn workers(mut self, workers: usize) -> Self {
        self.config.workers = workers;
        self
    }

    /// Per-worker queue capacity, in batches. Default 1024.
    pub fn queue_capacity(mut self, batches: usize) -> Self {
        self.config.queue_capacity = batches;
        self
    }

    /// Capacity, in sealed batches, of the queue from all workers to the folder. When it fills,
    /// workers block, their queues fill, and the [`OverloadPolicy`] applies. Default 256.
    pub fn folder_queue_capacity(mut self, batches: usize) -> Self {
        self.config.folder_queue_capacity = batches;
        self
    }

    /// How often a worker hands its pending contributions to the folder. Default 100 ms.
    pub fn seal_interval(mut self, interval: Duration) -> Self {
        self.config.seal_interval = interval;
        self
    }

    /// How often the folder publishes a snapshot and re-evaluates the watermark. Default 250 ms.
    pub fn snapshot_interval(mut self, interval: Duration) -> Self {
        self.config.snapshot_interval = interval;
        self
    }

    /// What to do when a worker queue is full. Default [`OverloadPolicy::Block`].
    pub fn overload(mut self, policy: OverloadPolicy) -> Self {
        self.config.overload = policy;
        self
    }

    /// Retention of the per-worker engines. Default: ten minutes at second resolution.
    pub fn engine_retention(mut self, retention: Retention) -> Self {
        self.config.engine_retention = retention;
        self
    }

    /// Retention of the published history. Default: keep everything, which grows without bound.
    pub fn retention(mut self, retention: Retention) -> Self {
        self.config.retention = retention;
        self
    }

    /// Keep a log of what the workers ingest, and replay the log from earlier runs before
    /// [`build`](Self::build) returns.
    ///
    /// Each worker appends every batch it admits to its own log before folding it. On the next
    /// start the runtime reads those logs back through the normal pipeline, so the state is
    /// rebuilt. The log is the *input*: accreta cannot write aggregate state out yet. See
    /// [`FileLog`](crate::FileLog) for the bundled backend and `docs/persistence.md` for what is
    /// and is not guaranteed. In short: [`Runtime::flush`] is the durability point, and the log
    /// grows without bound.
    ///
    /// Recovery needs the same schema. Replayed samples are not logged a second time, so
    /// restarting repeatedly does not duplicate data. The worker count and the partitioner may
    /// change between runs.
    ///
    /// ```
    /// use accreta::aggregate_set::Schema;
    /// use accreta::aggregates::Sum;
    /// use accretart::{Batch, MemoryLog, Runtime};
    /// use chrono::{TimeZone, Utc};
    ///
    /// let mut builder = Schema::builder();
    /// builder.dimension("host").measure("value").with::<Sum<f64>>();
    /// let schema = builder.build().unwrap();
    /// let t0 = Utc.with_ymd_and_hms(2026, 3, 15, 10, 0, 0).unwrap();
    ///
    /// // First run: write something and make it durable.
    /// let log = MemoryLog::new();
    /// let runtime = Runtime::builder(schema.clone())
    ///     .persistence(log.clone())
    ///     .build()
    ///     .unwrap();
    /// let mut batch = Batch::new();
    /// batch.push(t0, [1.0], ["web-1"]);
    /// batch.push(t0, [2.0], ["web-1"]);
    /// runtime.producer().submit(batch).unwrap();
    /// runtime.flush().unwrap(); // durable from here on
    /// drop(runtime);
    ///
    /// // Second run, from the same log: the state is back before `build` returns.
    /// let restarted = Runtime::builder(schema).persistence(log).build().unwrap();
    /// assert_eq!(restarted.stats().recovered_samples, 2);
    /// ```
    pub fn persistence(mut self, persistence: impl Persistence) -> Self {
        self.persistence = Some(Arc::new(persistence));
        self
    }

    /// Subscribe before the runtime exists, so that periods which closed during recovery are
    /// announced to you.
    ///
    /// A subscription made with [`Runtime::subscribe`] only sees what happens afterwards, and
    /// recovery happens inside [`build`](Self::build). During recovery nothing is announced; when
    /// it ends, one update lists every period the replayed data closed. Consumers that key on
    /// the period (as they should: a period's identity is stable) can treat it as a repeat of
    /// what they saw before the restart.
    ///
    /// Call after [`subscription_capacity`](Self::subscription_capacity) if you set it.
    pub fn with_subscription(mut self) -> (Self, Subscription) {
        let (tx, rx) = mpsc::sync_channel(self.config.subscription_capacity.max(1));
        self.pre_subscribers.push(tx);
        (self, Subscription { rx })
    }

    /// Replace the default [`RoundRobin`] partitioner.
    pub fn partitioner(mut self, partitioner: impl Partitioner) -> Self {
        self.partitioner = Some(Box::new(partitioner));
        self
    }

    /// The levels at which periods are closed and revised. Default: every level from
    /// [`BucketLevel::Minute`] up. Pass an empty list to turn period close off entirely.
    pub fn close_levels(mut self, levels: impl IntoIterator<Item = BucketLevel>) -> Self {
        let mut levels: Vec<_> = levels.into_iter().collect();
        levels.sort();
        levels.dedup();
        self.config.close_levels = levels;
        self
    }

    /// How far behind the newest data a sample may arrive and still be expected before its period
    /// closes. The watermark is the slowest active worker's newest event time minus this.
    /// Default 5 seconds.
    pub fn allowed_lateness(mut self, lateness: Duration) -> Self {
        self.config.allowed_lateness = lateness;
        self
    }

    /// How long a worker may stay quiet before it stops holding the watermark back. `None` waits
    /// for every worker indefinitely, so a worker that never receives data blocks all closing.
    /// Default `Some(5 s)`.
    pub fn idle_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.config.idle_timeout = timeout;
        self
    }

    /// Whether shutdown closes every period still open, reporting them with
    /// [`CloseReason::EndOfInput`](crate::CloseReason::EndOfInput). Default `true`.
    pub fn close_on_shutdown(mut self, close: bool) -> Self {
        self.config.close_on_shutdown = close;
        self
    }

    /// The clock used to decide whether a worker is idle. Default [`SystemClock`](crate::SystemClock).
    pub fn clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.config.clock = clock;
        self
    }

    /// How many unread updates a subscription may hold before the folder waits for its reader.
    /// Default 1024.
    pub fn subscription_capacity(mut self, updates: usize) -> Self {
        self.config.subscription_capacity = updates;
        self
    }

    /// How far ahead of the wall clock an observation's timestamp may be. Observations beyond it
    /// are discarded before they can touch the watermark, and counted in
    /// [`RuntimeStats::future_rejected`]. `None` disables the check. Default one hour.
    ///
    /// One timestamp decades ahead would otherwise move the watermark with it and close every
    /// period before it. The limit is checked against the runtime's [`Clock`], so it also rejects
    /// synthetic data dated in the future; disable it for that.
    pub fn max_future_skew(mut self, skew: Option<Duration>) -> Self {
        self.config.max_future_skew = skew;
        self
    }

    /// Limit every dimension to at most `limit` distinct values, shared across all workers.
    /// Values beyond it are handled by the [`CardinalityPolicy`]. Default: no limit.
    pub fn max_dimension_values(mut self, limit: usize) -> Self {
        self.config.dimension_limit = Some(limit);
        self
    }

    /// Limit one dimension to at most `limit` distinct values, overriding
    /// [`max_dimension_values`](Self::max_dimension_values) for it.
    pub fn max_values_for(mut self, dimension: DimensionId, limit: usize) -> Self {
        self.config
            .dimension_limits
            .push((usize::from(dimension.0), limit));
        self
    }

    /// What happens to a sample whose dimension value would exceed its limit. Default
    /// [`CardinalityPolicy::overflow`]: keep the sample under the label `__other__`.
    pub fn cardinality_policy(mut self, policy: CardinalityPolicy) -> Self {
        self.config.cardinality_policy = policy;
        self
    }

    /// Budget for the published history, in group entries summed over every bucket of every
    /// level. Memory follows this number far more closely than it follows the sample rate.
    ///
    /// When the budget is exceeded the runtime sheds resolution through the
    /// [`shed_tiers`](Self::shed_tiers) and, if that is not enough, stops admitting new dimension
    /// values until usage falls back under 80 % of the budget. Default: no budget.
    pub fn max_groups(mut self, groups: usize) -> Self {
        self.config.max_groups = Some(groups);
        self
    }

    /// Retention policies to move through, in order, when the [`max_groups`](Self::max_groups)
    /// budget is exceeded. Each replaces the base [`retention`](Self::retention) while it is in
    /// force, so list successively *tighter* windows, typically at the finest levels. Dropping
    /// fine-grained buckets sheds detail; the coarser levels keep the totals. Default: none.
    pub fn shed_tiers(mut self, tiers: impl IntoIterator<Item = Retention>) -> Self {
        self.config.shed_tiers = tiers.into_iter().collect();
        self
    }

    /// How often the budget is measured. Default one second.
    pub fn governor_interval(mut self, interval: Duration) -> Self {
        self.config.governor_interval = interval;
        self
    }

    /// Validate the settings and start the threads.
    pub fn build(self) -> Result<Runtime, BuildError> {
        let Self {
            schema,
            config,
            partitioner,
            persistence,
            pre_subscribers,
        } = self;
        if config.workers == 0 {
            return Err(BuildError::ZeroWorkers);
        }
        if config.queue_capacity == 0 {
            return Err(BuildError::ZeroCapacity("queue_capacity"));
        }
        if config.folder_queue_capacity == 0 {
            return Err(BuildError::ZeroCapacity("folder_queue_capacity"));
        }
        if config.subscription_capacity == 0 {
            return Err(BuildError::ZeroCapacity("subscription_capacity"));
        }
        if config.dimension_limit == Some(0) || config.dimension_limits.iter().any(|&(_, l)| l == 0)
        {
            return Err(BuildError::ZeroCapacity("dimension value limit"));
        }
        if config.max_groups == Some(0) {
            return Err(BuildError::ZeroCapacity("max_groups"));
        }
        let dimensions = schema.dimension_count();
        if let Some(&(bad, _)) = config
            .dimension_limits
            .iter()
            .find(|&&(d, _)| d >= dimensions)
        {
            return Err(BuildError::UnknownDimension(bad));
        }
        let guard = if config.dimension_limit.is_some()
            || !config.dimension_limits.is_empty()
            || config.max_groups.is_some()
        {
            let mut limits = vec![config.dimension_limit.unwrap_or(usize::MAX); dimensions];
            for &(dimension, limit) in &config.dimension_limits {
                limits[dimension] = limit;
            }
            Some(Arc::new(Guard::new(
                limits,
                config.cardinality_policy.clone(),
            )))
        } else {
            None
        };

        let mut writers: Vec<Option<Box<dyn LogWriter>>> = Vec::with_capacity(config.workers);
        for worker in 0..config.workers {
            writers.push(match &persistence {
                Some(p) => Some(
                    p.open_writer(worker, &schema)
                        .map_err(BuildError::Persistence)?,
                ),
                None => None,
            });
        }

        let snapshot = Arc::new(ArcSwap::from_pointee(
            RollupEngine::merging_with_retention(schema.clone(), config.retention).snapshot(),
        ));
        let counters = Arc::new(FolderCounters::default());
        let subscribers = Arc::new(Subscribers::default());
        for tx in pre_subscribers {
            subscribers.add(tx);
        }
        let recovering = Arc::new(AtomicBool::new(persistence.is_some()));
        let watermark = Arc::new(AtomicI64::new(NO_WATERMARK));
        let (sealed_tx, sealed_rx) = mpsc::sync_channel::<ToFolder>(config.folder_queue_capacity);

        let mut senders = Vec::with_capacity(config.workers);
        let mut worker_counters = Vec::with_capacity(config.workers);
        let mut worker_args = Vec::with_capacity(config.workers);
        for _ in 0..config.workers {
            let (tx, rx) = mpsc::sync_channel::<Msg>(config.queue_capacity);
            let c = Arc::new(WorkerCounters::default());
            senders.push(tx);
            worker_counters.push(c.clone());
            worker_args.push((rx, c));
        }

        let shared = Arc::new(Shared {
            senders,
            partitioner: partitioner.unwrap_or_else(|| Box::new(RoundRobin::default())),
            overload: config.overload,
            closed: AtomicBool::new(false),
            submit: SubmitCounters::default(),
            workers: worker_counters,
            folder: counters.clone(),
            recovery: RecoveryCounters::default(),
        });

        let mut runtime = Runtime {
            shared,
            snapshot: snapshot.clone(),
            subscribers: subscribers.clone(),
            watermark: watermark.clone(),
            subscription_capacity: config.subscription_capacity,
            workers: Vec::with_capacity(config.workers),
            folder: None,
        };

        let touch_level = config.close_levels.iter().min().copied();
        for (i, ((rx, c), log)) in worker_args.into_iter().zip(writers).enumerate() {
            let engine = Engine::with_retention(schema.clone(), config.engine_retention);
            let tx = sealed_tx.clone();
            let interval = config.seal_interval;
            let admission = Admission {
                guard: guard.clone().map(LocalGuard::new),
                clock: config.clock.clone(),
                max_future_skew: config
                    .max_future_skew
                    .map(|d| chrono::Duration::from_std(d).unwrap_or(chrono::Duration::MAX)),
            };
            let handle = thread::Builder::new()
                .name(format!("accretart-worker-{i}"))
                .spawn(move || {
                    worker_loop(WorkerSetup {
                        index: i,
                        engine,
                        rx,
                        tx,
                        counters: c,
                        seal_interval: interval,
                        touch_level,
                        admission,
                        log,
                    })
                })?;
            runtime.workers.push(handle);
        }
        drop(sealed_tx);

        let recovery_schema = schema.clone();
        let folder_cfg = FolderConfig {
            schema,
            retention: config.retention,
            publish_interval: config.snapshot_interval,
            workers: config.workers,
            close_levels: config.close_levels,
            allowed_lateness: chrono::Duration::from_std(config.allowed_lateness)
                .unwrap_or(chrono::Duration::MAX),
            idle_timeout: config.idle_timeout,
            close_on_shutdown: config.close_on_shutdown,
            clock: config.clock,
            max_groups: config.max_groups,
            shed_tiers: config.shed_tiers,
            governor_interval: config.governor_interval,
            guard,
        };
        let folder_shared = FolderShared {
            recovering: recovering.clone(),
            snapshot,
            counters,
            subscribers,
            watermark,
        };
        runtime.folder = Some(
            thread::Builder::new()
                .name("accretart-folder".into())
                .spawn(move || folder_loop(folder_cfg, folder_shared, sealed_rx))?,
        );
        if let Some(persistence) = persistence {
            runtime.recover(&*persistence, &recovery_schema, &recovering)?;
        }
        Ok(runtime)
    }
}

/// The running pipeline. Dropping it shuts it down; call [`Runtime::shutdown`] to also get the
/// final state.
pub struct Runtime {
    shared: Arc<Shared>,
    snapshot: Arc<ArcSwap<RollupSnapshot>>,
    subscribers: Arc<Subscribers>,
    watermark: Arc<AtomicI64>,
    subscription_capacity: usize,
    workers: Vec<JoinHandle<()>>,
    folder: Option<JoinHandle<()>>,
}

/// The state left behind by [`Runtime::shutdown`].
#[derive(Debug)]
pub struct Shutdown {
    /// Everything that was accepted before shutdown, fully folded.
    pub snapshot: Arc<RollupSnapshot>,
    /// Final counters.
    pub stats: RuntimeStats,
    /// Threads that ended by panicking. Zero in a healthy run.
    pub panicked_threads: usize,
}

impl Shutdown {
    /// The final snapshot.
    pub fn snapshot(&self) -> &RollupSnapshot {
        &self.snapshot
    }
}

impl Runtime {
    /// Start configuring a runtime for `schema`.
    pub fn builder(schema: Schema) -> RuntimeBuilder {
        RuntimeBuilder {
            schema,
            config: Config::defaults(),
            partitioner: None,
            persistence: None,
            pre_subscribers: Vec::new(),
        }
    }

    /// A new submission handle. Clone it freely and move it to other threads.
    pub fn producer(&self) -> Producer {
        Producer {
            shared: self.shared.clone(),
        }
    }

    /// The most recently published snapshot. Cheap; readers never block the pipeline.
    ///
    /// Snapshots are published every `snapshot_interval` while data arrives, so they lag the
    /// newest submissions by up to `seal_interval + snapshot_interval` plus queueing time.
    pub fn snapshot(&self) -> Arc<RollupSnapshot> {
        self.snapshot.load_full()
    }

    /// The event-time watermark: the instant before which no more data is expected.
    ///
    /// `None` until every active worker has reported data. Periods ending at or before it have
    /// been announced as closed. It never moves backwards.
    pub fn watermark(&self) -> Option<DateTime<Utc>> {
        match self.watermark.load(Acquire) {
            NO_WATERMARK => None,
            millis => DateTime::from_timestamp_millis(millis),
        }
    }

    /// Receive the closed and revised periods from now on. Earlier updates are not replayed.
    ///
    /// Updates arrive in batches, one per snapshot interval at most. The channel holds
    /// [`subscription_capacity`](RuntimeBuilder::subscription_capacity) of them; a reader that
    /// falls further behind than that stalls the folder, so drain it from a thread that keeps
    /// running. The subscription ends when the runtime is shut down and dropped.
    ///
    /// ```
    /// use accreta::aggregate_set::Schema;
    /// use accreta::aggregates::Sum;
    /// use accreta::BucketLevel;
    /// use accretart::{Batch, Runtime};
    /// use chrono::{TimeZone, Utc};
    ///
    /// let mut builder = Schema::builder();
    /// builder.dimension("host").measure("value").with::<Sum<f64>>();
    /// let schema = builder.build().unwrap();
    ///
    /// let runtime = Runtime::builder(schema)
    ///     .workers(1)
    ///     .close_levels([BucketLevel::Minute])
    ///     .build()
    ///     .unwrap();
    /// let updates = runtime.subscribe();
    ///
    /// let t0 = Utc.with_ymd_and_hms(2026, 3, 15, 10, 5, 20).unwrap();
    /// let mut batch = Batch::new();
    /// batch.push(t0, [1.0], ["server-a"]);
    /// runtime.producer().submit(batch).unwrap();
    ///
    /// // Shutting down closes whatever is still open, so the minute is reported.
    /// let _ = runtime.shutdown();
    /// let closed: Vec<_> = updates.into_iter().flat_map(|u| u.closed).collect();
    /// assert_eq!(closed.len(), 1);
    /// assert_eq!(closed[0].start, BucketLevel::Minute.truncate(t0));
    /// ```
    pub fn subscribe(&self) -> Subscription {
        self.subscribe_with_capacity(self.subscription_capacity)
    }

    /// Like [`Runtime::subscribe`] with an explicit queue capacity (at least 1).
    pub fn subscribe_with_capacity(&self, capacity: usize) -> Subscription {
        let (tx, rx) = mpsc::sync_channel(capacity.max(1));
        self.subscribers.add(tx);
        Subscription { rx }
    }

    /// Replay the log from earlier runs through the pipeline, then flush so that the state is
    /// published and the periods it closed are announced in one update.
    fn recover(
        &self,
        persistence: &dyn Persistence,
        schema: &Schema,
        recovering: &AtomicBool,
    ) -> Result<(), BuildError> {
        let producer = self.producer();
        let counters = &self.shared.recovery;
        let outcome = persistence.replay(schema, &mut |bytes| {
            let batch = decode_record(bytes)?;
            counters.batches.fetch_add(1, Relaxed);
            counters.samples.fetch_add(batch.len() as u64, Relaxed);
            if producer.submit_recovered(batch) {
                Ok(())
            } else {
                Err(PersistenceError::Other(
                    "a runtime thread stopped during recovery".into(),
                ))
            }
        });
        // Whatever happened, recovery is over: let the folder announce again.
        recovering.store(false, Release);
        let report = outcome.map_err(BuildError::Recovery)?;
        counters.torn_tails.store(report.torn_tails, Relaxed);
        self.flush()
            .map_err(|e| BuildError::Recovery(PersistenceError::Other(e.to_string())))
    }

    /// Current counters.
    pub fn stats(&self) -> RuntimeStats {
        self.shared.stats()
    }

    /// Each worker's counters, in worker order. See [`WorkerStats`].
    pub fn worker_stats(&self) -> Vec<WorkerStats> {
        self.shared
            .workers
            .iter()
            .map(|w| WorkerStats {
                applied: w.applied.load(Relaxed),
                late_folded: w.late_folded.load(Relaxed),
                expired: w.expired.load(Relaxed),
                malformed: w.malformed.load(Relaxed),
                future_rejected: w.future_rejected.load(Relaxed),
                cardinality_rejected: w.cardinality_rejected.load(Relaxed),
                cardinality_overflowed: w.cardinality_overflowed.load(Relaxed),
                batches_sealed: w.sealed.load(Relaxed),
            })
            .collect()
    }

    /// Wait until everything submitted so far is visible.
    ///
    /// When `flush` returns `Ok`, every batch whose [`Producer::submit`] returned `Ok` before
    /// `flush` was called has been ingested, folded and published:
    ///
    /// * [`Runtime::snapshot`] already includes it, without waiting for the next interval;
    /// * the periods it closed or revised have been delivered to every subscription, so
    ///   [`Subscription::try_recv`] finds them without blocking;
    /// * [`RuntimeStats`] and [`WorkerStats`] include it.
    ///
    /// Batches submitted while the flush runs may or may not be included.
    ///
    /// It is a read-your-writes barrier, not a shutdown: nothing is closed by the end of the
    /// input, the watermark follows its usual rules, and the runtime keeps running. Flushing
    /// costs one extra seal per worker, so use it where the result is needed (a test, a request
    /// that must read its own data), not after every batch.
    ///
    /// Flushing waits for the queues ahead of it, so under heavy load it takes as long as it
    /// takes to drain them, and it blocks if a subscription's channel is full. Use
    /// [`Runtime::flush_timeout`] to bound the wait.
    ///
    /// ```
    /// use accreta::aggregate_set::Schema;
    /// use accreta::aggregates::Sum;
    /// use accreta::measures::MeasureId;
    /// use accreta::{BucketLevel, DimensionId, DimensionMask};
    /// use accretart::{Batch, Runtime};
    /// use chrono::{Duration, TimeZone, Utc};
    ///
    /// let mut builder = Schema::builder();
    /// builder.dimension("host").measure("value").with::<Sum<f64>>();
    /// let schema = builder.build().unwrap();
    /// let runtime = Runtime::builder(schema).workers(2).build().unwrap();
    ///
    /// let t0 = Utc.with_ymd_and_hms(2026, 3, 15, 10, 0, 0).unwrap();
    /// let mut batch = Batch::new();
    /// batch.push(t0, [4.0], ["web-1"]);
    /// batch.push(t0, [6.0], ["web-1"]);
    /// runtime.producer().submit(batch).unwrap();
    ///
    /// // Without the flush the snapshot may still be empty; with it, the data is there.
    /// runtime.flush().unwrap();
    /// let day = BucketLevel::Day.truncate(t0);
    /// let totals = runtime
    ///     .snapshot()
    ///     .query_range_by_value(
    ///         BucketLevel::Day,
    ///         day,
    ///         day + Duration::days(1),
    ///         MeasureId(0),
    ///         DimensionMask::new().with(DimensionId(0)),
    ///     )
    ///     .unwrap();
    /// let sum = totals[&vec!["web-1".to_string()]].get::<Sum<f64>>().unwrap().value();
    /// assert_eq!(sum, 10.0);
    /// ```
    pub fn flush(&self) -> Result<(), FlushError> {
        self.flush_inner(None)
    }

    /// Like [`Runtime::flush`], but give up after `timeout` with [`FlushError::Timeout`]. The
    /// flush is not cancelled: it still completes in the background.
    pub fn flush_timeout(&self, timeout: Duration) -> Result<(), FlushError> {
        self.flush_inner(Some(timeout))
    }

    fn flush_inner(&self, timeout: Option<Duration>) -> Result<(), FlushError> {
        let barrier = Arc::new(Barrier::new(self.shared.senders.len()));
        // A control message goes through the same queue as the data, so it waits its turn behind
        // every batch already queued, whatever the overload policy.
        for tx in &self.shared.senders {
            if tx.send(Msg::Flush(barrier.clone())).is_err() {
                return Err(FlushError::PipelineDown);
            }
        }
        let deadline = timeout.map(|t| Instant::now() + t);
        loop {
            if barrier.wait(Duration::from_millis(20)) {
                return match barrier.error() {
                    Some(message) => Err(FlushError::Persistence(message)),
                    None => Ok(()),
                };
            }
            if self.workers.iter().any(|w| w.is_finished())
                || self.folder.as_ref().is_some_and(|f| f.is_finished())
            {
                return Err(FlushError::PipelineDown);
            }
            if deadline.is_some_and(|d| Instant::now() >= d) {
                return Err(FlushError::Timeout);
            }
        }
    }

    /// Stop accepting data, drain every queue, fold everything and return the final state.
    pub fn shutdown(mut self) -> Shutdown {
        let panicked_threads = self.stop_all();
        Shutdown {
            snapshot: self.snapshot.load_full(),
            stats: self.shared.stats(),
            panicked_threads,
        }
    }

    fn stop_all(&mut self) -> usize {
        self.shared.closed.store(true, Release);
        for tx in &self.shared.senders {
            // A worker that already exited has dropped its receiver; nothing to stop.
            let _ = tx.send(Msg::Stop);
        }
        let mut panicked = 0;
        for handle in self.workers.drain(..) {
            if handle.join().is_err() {
                panicked += 1;
            }
        }
        if let Some(handle) = self.folder.take()
            && handle.join().is_err()
        {
            panicked += 1;
        }
        panicked
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        self.stop_all();
    }
}
