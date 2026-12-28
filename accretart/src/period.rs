//! What consumers receive: closed and revised periods.

use std::sync::Arc;
use std::sync::mpsc::{IntoIter, Iter, Receiver, RecvError, RecvTimeoutError, TryRecvError};
use std::time::Duration;

use accreta::{BucketLevel, RollupSnapshot};
use chrono::{DateTime, Utc};

/// One time window at one level, such as "the minute starting 10:05".
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Period {
    /// The bucket level of the window.
    pub level: BucketLevel,
    /// The first instant of the window; always aligned to `level`.
    pub start: DateTime<Utc>,
}

impl Period {
    /// The first instant after the window.
    pub fn end(&self) -> DateTime<Utc> {
        self.level.bucket_end(self.start)
    }
}

/// Why a [`PeriodUpdate`] closed its periods.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseReason {
    /// The watermark passed the end of each period.
    Watermark,
    /// The runtime shut down with `close_on_shutdown` set. These periods were still open: more
    /// data for them may well have arrived had the input continued.
    EndOfInput,
}

/// A batch of period events, all consistent with one snapshot.
#[derive(Debug, Clone)]
pub struct PeriodUpdate {
    /// A snapshot holding the final-so-far data of every period in `closed` and `revised`.
    pub snapshot: Arc<RollupSnapshot>,
    /// The watermark this update was computed at, if one exists yet.
    pub watermark: Option<DateTime<Utc>>,
    /// Why the periods in `closed` were closed.
    pub reason: CloseReason,
    /// Periods that held data and are now complete: the watermark passed their end.
    pub closed: Vec<Period>,
    /// Periods that were already closed, and whose data changed afterwards because late samples
    /// arrived. Read them again from `snapshot`. A revised period may never have been reported
    /// closed: a late sample can create a period that had no data when the watermark passed it.
    pub revised: Vec<Period>,
}

/// A stream of [`PeriodUpdate`]s. Created by [`Runtime::subscribe`](crate::Runtime::subscribe).
///
/// The channel behind it is bounded. A subscriber that stops reading eventually blocks the folder
/// thread, which backs up the whole pipeline, so drain it from a thread that keeps running.
#[derive(Debug)]
pub struct Subscription {
    pub(crate) rx: Receiver<PeriodUpdate>,
}

impl Subscription {
    /// Block until the next update. Fails once the runtime has shut down and the queue is empty.
    pub fn recv(&self) -> Result<PeriodUpdate, RecvError> {
        self.rx.recv()
    }

    /// The next update if one is waiting.
    pub fn try_recv(&self) -> Result<PeriodUpdate, TryRecvError> {
        self.rx.try_recv()
    }

    /// Block for at most `timeout`.
    pub fn recv_timeout(&self, timeout: Duration) -> Result<PeriodUpdate, RecvTimeoutError> {
        self.rx.recv_timeout(timeout)
    }

    /// Iterate over updates, blocking between them, until the runtime shuts down.
    pub fn iter(&self) -> Iter<'_, PeriodUpdate> {
        self.rx.iter()
    }
}

impl IntoIterator for Subscription {
    type Item = PeriodUpdate;
    type IntoIter = IntoIter<PeriodUpdate>;

    fn into_iter(self) -> Self::IntoIter {
        self.rx.into_iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn period_end_follows_the_calendar() {
        let feb = Utc.with_ymd_and_hms(2026, 2, 1, 0, 0, 0).unwrap();
        let period = Period {
            level: BucketLevel::Month,
            start: feb,
        };
        assert_eq!(
            period.end(),
            Utc.with_ymd_and_hms(2026, 3, 1, 0, 0, 0).unwrap()
        );
    }
}
