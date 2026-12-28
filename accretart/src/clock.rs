//! The clock behind idle detection and the future-skew check.
//!
//! Both are judged against wall-clock time. Event time, the timestamps carried by the data,
//! never comes from a `Clock`: it only ever comes from the observations themselves.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};

/// A source of monotonic time.
pub trait Clock: Send + Sync + 'static {
    /// The current instant, for measuring how long a worker has been quiet.
    fn now(&self) -> Instant;

    /// The current wall-clock time, for the future-skew check.
    fn utc_now(&self) -> DateTime<Utc>;
}

/// The real clock: [`Instant::now`].
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn utc_now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

/// A clock that only moves when told to, for deterministic tests of idle handling.
///
/// ```
/// use std::time::Duration;
/// use accretart::{Clock, ManualClock};
///
/// let clock = ManualClock::new();
/// let before = clock.now();
/// clock.advance(Duration::from_secs(6));
/// assert_eq!(clock.now() - before, Duration::from_secs(6));
/// ```
#[derive(Debug)]
pub struct ManualClock {
    base: Instant,
    base_utc: DateTime<Utc>,
    offset_nanos: AtomicU64,
}

impl ManualClock {
    /// A clock frozen at the moment of creation.
    pub fn new() -> Self {
        Self::starting_at(Utc::now())
    }

    /// A clock frozen at `utc`, so the wall-clock reading is the same in every run.
    pub fn starting_at(utc: DateTime<Utc>) -> Self {
        Self {
            base: Instant::now(),
            base_utc: utc,
            offset_nanos: AtomicU64::new(0),
        }
    }

    /// Move the clock forward by `by`.
    pub fn advance(&self, by: Duration) {
        let nanos = u64::try_from(by.as_nanos()).unwrap_or(u64::MAX);
        self.offset_nanos.fetch_add(nanos, Ordering::SeqCst);
    }
}

impl Default for ManualClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Instant {
        self.base + Duration::from_nanos(self.offset_nanos.load(Ordering::SeqCst))
    }

    fn utc_now(&self) -> DateTime<Utc> {
        let nanos = i64::try_from(self.offset_nanos.load(Ordering::SeqCst)).unwrap_or(i64::MAX);
        self.base_utc + chrono::Duration::nanoseconds(nanos)
    }
}
