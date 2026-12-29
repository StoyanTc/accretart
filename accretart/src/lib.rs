//! # accretart
//!
//! An embeddable runtime for [`accreta`]. accreta supplies the mergeable aggregation state and
//! the single-owner [`Engine`](accreta::Engine); accretart adds what turns it into something many
//! threads can feed concurrently, and tells consumers when a time period is complete:
//!
//! ```text
//! producers --> bounded queues --> workers (one Engine each) --seal--> folder --> snapshots
//!                    ^                                                   |  \
//!                    +------------- backpressure / overload policy ------+   +--> watermark
//!                                                                              --> closed / revised periods
//! ```
//!
//! * **Producers** hold cheap [`Producer`] handles and submit [`Batch`]es.
//! * A [`Partitioner`] picks a worker for each batch (round-robin by default).
//! * Each **worker** owns an [`Engine`](accreta::Engine) and never shares mutable state. On a timer
//!   it *seals* its pending contributions into an owned batch and sends it on, together with its
//!   newest event time.
//! * One **folder** thread merges every worker's batches by dimension *value*
//!   ([`RollupEngine::merging`](accreta::RollupEngine::merging)), publishes immutable
//!   [`RollupSnapshot`](accreta::RollupSnapshot)s that readers load without blocking anything, and
//!   advances the watermark.
//!
//! ## Watermarks and period close
//!
//! The **watermark** is the instant before which no more data is expected. It is the newest
//! event time of the *slowest active worker*, minus the allowed lateness
//! ([`RuntimeBuilder::allowed_lateness`]). A worker that has been quiet for longer than the idle
//! timeout is left out; a worker that has never reported holds the watermark back until it
//! reports or times out. The watermark never moves backwards.
//!
//! A period **closes** when the watermark passes its end. Subscribers ([`Runtime::subscribe`])
//! receive a [`PeriodUpdate`] listing the periods that closed, with a snapshot that contains
//! their data.
//!
//! Closing is a statement about expectation, not a barrier. A sample that still arrives for a
//! closed period is folded in as usual, because accreta never double counts late data, and the
//! period is then reported in [`PeriodUpdate::revised`] so consumers can read it again.
//!
//! "Seal" here is accreta's term: detaching a worker's pending contributions. It has nothing to
//! do with a period being final; that is what "close" means.
//!
//! ## Reading what you wrote, and routing
//!
//! [`Runtime::flush`] waits until everything submitted so far is folded and published, including
//! the period updates it triggers. It is a barrier, not a shutdown.
//!
//! The [`Partitioner`] decides where data goes. [`RoundRobin`] queues whole batches in turn;
//! [`KeySharded`] sends each series to one worker, which keeps worker state disjoint but cannot
//! spread a hot series. See `docs/flush-and-routing.md` for the trade-offs.
//!
//! ## Protecting the pipeline
//!
//! Three safeguards keep bad input and growth from taking the process down; see
//! `docs/memory-governor.md` in the repository for the reasoning.
//!
//! * [`RuntimeBuilder::max_future_skew`]: observations dated too far ahead of the wall clock are
//!   refused, so one broken producer cannot drag the watermark years ahead. On by default (one
//!   hour).
//! * [`RuntimeBuilder::max_dimension_values`]: at most N distinct values per dimension, shared
//!   by all workers. Values beyond the limit are rejected or folded into an overflow group,
//!   per [`CardinalityPolicy`].
//! * [`RuntimeBuilder::max_groups`]: a budget for the published history. Going over it moves the
//!   runtime through [`RuntimeBuilder::shed_tiers`], tighter retention that drops detail but not
//!   totals, and finally stops admitting new dimension values.
//!
//! ```
//! use accreta::aggregate_set::Schema;
//! use accreta::aggregates::Sum;
//! use accretart::{Batch, CardinalityPolicy, Runtime};
//! use chrono::{TimeZone, Utc};
//!
//! let mut builder = Schema::builder();
//! builder.dimension("user").measure("value").with::<Sum<f64>>();
//! let schema = builder.build().unwrap();
//!
//! let runtime = Runtime::builder(schema)
//!     .workers(1)
//!     .max_dimension_values(2)
//!     .cardinality_policy(CardinalityPolicy::Reject)
//!     .build()
//!     .unwrap();
//!
//! let t0 = Utc.with_ymd_and_hms(2026, 3, 15, 10, 0, 0).unwrap();
//! let mut batch = Batch::new();
//! for user in ["alice", "bob", "carol"] {
//!     batch.push(t0, [1.0], [user]);
//! }
//! runtime.producer().submit(batch).unwrap();
//!
//! // The third distinct user went over the limit of two and was refused.
//! runtime.flush().unwrap();
//! assert_eq!(runtime.stats().cardinality_rejected, 1);
//! ```
//!
//! ## Surviving restarts
//!
//! [`RuntimeBuilder::persistence`] makes each worker log what it ingests, and replays the log from
//! earlier runs before [`build`](RuntimeBuilder::build) returns. accreta cannot yet write
//! aggregate state out, so the *input* is what is logged; see `docs/persistence.md` for what that
//! guarantees and what it does not. In short: [`Runtime::flush`] is the durability point,
//! [`FileLog`] is the bundled file backend, [`MemoryLog`] is a reference implementation, and the
//! log grows without bound.
//!
//! ## Examples
//!
//! Runnable programs live in the crate's `examples/` directory:
//! `basic` (one thread, read totals at the end), `multi_producer` (concurrent producers and a
//! reader polling snapshots, `-- sharded` for key-sharded routing), `period_close` (closed and
//! revised periods), `governor` (the three safeguards above), `flush` (read your own writes) and
//! `key_sharded` (how the two routing strategies spread load), `persistence` (a restart that
//! gets its data back) and `custom_persistence` (writing a backend).
//!
//! ## Example
//! ```
//! use accreta::aggregate_set::Schema;
//! use accreta::aggregates::{Count, Sum};
//! use accreta::measures::MeasureId;
//! use accreta::{BucketLevel, DimensionId, DimensionMask};
//! use accretart::{Batch, Runtime};
//! use chrono::{Duration, TimeZone, Utc};
//!
//! let mut builder = Schema::builder();
//! builder
//!     .dimension("host")
//!     .measure("value")
//!     .with::<Sum<f64>>()
//!     .with_any::<Count>();
//! let schema = builder.build().unwrap();
//!
//! let runtime = Runtime::builder(schema).workers(2).build().unwrap();
//! let producer = runtime.producer();
//!
//! let t0 = Utc.with_ymd_and_hms(2026, 3, 15, 10, 5, 0).unwrap();
//! let mut batch = Batch::new();
//! batch.push(t0, [12.0], ["server-a"]);
//! batch.push(t0 + Duration::seconds(1), [8.0], ["server-a"]);
//! producer.submit(batch).unwrap();
//!
//! // Wait until everything submitted so far is visible, then read while the runtime keeps running.
//! runtime.flush().unwrap();
//! let day = BucketLevel::Day.truncate(t0);
//! let totals = runtime
//!     .snapshot()
//!     .query_range_by_value(
//!         BucketLevel::Day,
//!         day,
//!         day + Duration::days(1),
//!         MeasureId(0),
//!         DimensionMask::new().with(DimensionId(0)),
//!     )
//!     .unwrap();
//! let sum = totals[&vec!["server-a".to_string()]].get::<Sum<f64>>().unwrap().value();
//! assert_eq!(sum, 20.0);
//! ```

mod barrier;
mod batch;
mod clock;
mod config;
mod error;
mod folder;
mod guard;
mod partition;
mod period;
mod persistence;
mod runtime;
mod stats;
mod worker;

pub use batch::{Batch, Observation};
pub use clock::{Clock, ManualClock, SystemClock};
pub use config::OverloadPolicy;
pub use error::{BuildError, FlushError, SubmitError};
pub use guard::CardinalityPolicy;
pub use partition::{Granularity, KeySharded, Partitioner, RoundRobin};
pub use period::{CloseReason, Period, PeriodUpdate, Subscription};
pub use persistence::{
    FileLog, LogWriter, MemoryLog, Persistence, PersistenceError, ReplayReport, SyncPolicy,
};
pub use runtime::{Producer, Runtime, RuntimeBuilder, Shutdown};
pub use stats::{RuntimeStats, WorkerStats};
