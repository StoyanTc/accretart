//! The cardinality guard: bounds how many distinct values each dimension may take.
//!
//! Memory follows group cardinality, not sample rate, and group cardinality follows the number of
//! distinct dimension values. An identifier that never repeats (a request id, a session id) turns
//! every sample into a new group. The guard admits values first-come, first-served up to a limit
//! per dimension, shared by all workers, and applies a [`CardinalityPolicy`] to the rest.
//!
//! The fast path is a lookup in a worker-local set. Only a value the worker has not seen before
//! touches the shared registry, and a value that is already admitted needs just a read lock.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

/// What to do with a sample whose dimension value would exceed a limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CardinalityPolicy {
    /// Discard the whole sample, counting it in
    /// [`RuntimeStats::cardinality_rejected`](crate::RuntimeStats::cardinality_rejected).
    Reject,
    /// Keep the sample but replace the offending value with `label`, so its measures still count
    /// toward one shared "everything else" group. Counted in
    /// [`RuntimeStats::cardinality_overflowed`](crate::RuntimeStats::cardinality_overflowed).
    Overflow {
        /// The value that stands in for every value beyond the limit.
        label: String,
    },
}

impl CardinalityPolicy {
    /// The label [`CardinalityPolicy::overflow`] uses.
    pub const DEFAULT_LABEL: &'static str = "__other__";

    /// [`CardinalityPolicy::Overflow`] with the label `__other__`.
    pub fn overflow() -> Self {
        Self::Overflow {
            label: Self::DEFAULT_LABEL.to_owned(),
        }
    }
}

impl Default for CardinalityPolicy {
    fn default() -> Self {
        Self::overflow()
    }
}

pub(crate) struct Guard {
    /// Per dimension; `usize::MAX` means no explicit limit.
    limits: Vec<usize>,
    policy: CardinalityPolicy,
    registries: Vec<RwLock<HashSet<Box<str>>>>,
    /// Set by the memory governor: no new values are admitted while the budget is exceeded.
    pressure: AtomicBool,
}

impl Guard {
    pub(crate) fn new(limits: Vec<usize>, policy: CardinalityPolicy) -> Self {
        let registries = limits.iter().map(|_| RwLock::new(HashSet::new())).collect();
        Self {
            limits,
            policy,
            registries,
            pressure: AtomicBool::new(false),
        }
    }

    pub(crate) fn set_pressure(&self, on: bool) {
        self.pressure.store(on, Ordering::Release);
    }

    fn admit(&self, dim: usize, value: &str) -> bool {
        let registry = &self.registries[dim];
        if registry
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains(value)
        {
            return true;
        }
        if self.pressure.load(Ordering::Acquire) {
            return false;
        }
        let mut admitted = registry.write().unwrap_or_else(|e| e.into_inner());
        if admitted.contains(value) {
            return true;
        }
        if admitted.len() >= self.limits[dim] {
            return false;
        }
        admitted.insert(value.into());
        true
    }
}

/// The outcome of checking one sample's dimension values.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Check {
    Pass,
    Overflowed,
    Rejected,
}

/// A worker's view of the guard: a private cache of values already admitted.
pub(crate) struct LocalGuard {
    guard: Arc<Guard>,
    admitted: Vec<HashSet<Box<str>>>,
}

impl LocalGuard {
    pub(crate) fn new(guard: Arc<Guard>) -> Self {
        let admitted = guard.limits.iter().map(|_| HashSet::new()).collect();
        Self { guard, admitted }
    }

    /// Check, and under [`CardinalityPolicy::Overflow`] rewrite, a sample's dimension values.
    ///
    /// Positions beyond the schema's dimensions are left alone; the engine rejects such a sample
    /// as malformed.
    pub(crate) fn check(&mut self, dimensions: &mut [String]) -> Check {
        let mut overflowed = false;
        for (i, value) in dimensions.iter_mut().enumerate() {
            let Some(cache) = self.admitted.get_mut(i) else {
                break;
            };
            if cache.contains(value.as_str()) {
                continue;
            }
            if let CardinalityPolicy::Overflow { label } = &self.guard.policy
                && value == label
            {
                continue;
            }
            if self.guard.admit(i, value) {
                cache.insert(value.as_str().into());
                continue;
            }
            match &self.guard.policy {
                CardinalityPolicy::Reject => return Check::Rejected,
                CardinalityPolicy::Overflow { label } => {
                    value.clone_from(label);
                    overflowed = true;
                }
            }
        }
        if overflowed {
            Check::Overflowed
        } else {
            Check::Pass
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dims(values: &[&str]) -> Vec<String> {
        values.iter().map(|v| v.to_string()).collect()
    }

    #[test]
    fn admits_up_to_the_limit_then_overflows() {
        let guard = Arc::new(Guard::new(vec![2], CardinalityPolicy::overflow()));
        let mut local = LocalGuard::new(guard);
        let (mut a, mut b, mut c) = (dims(&["a"]), dims(&["b"]), dims(&["c"]));
        assert_eq!(local.check(&mut a), Check::Pass);
        assert_eq!(local.check(&mut b), Check::Pass);
        assert_eq!(local.check(&mut c), Check::Overflowed);
        assert_eq!(c, dims(&["__other__"]));
        // Values that were admitted stay admitted.
        let mut again = dims(&["a"]);
        assert_eq!(local.check(&mut again), Check::Pass);
    }

    #[test]
    fn the_limit_is_shared_between_workers() {
        let guard = Arc::new(Guard::new(vec![1], CardinalityPolicy::Reject));
        let (mut w1, mut w2) = (LocalGuard::new(guard.clone()), LocalGuard::new(guard));
        assert_eq!(w1.check(&mut dims(&["a"])), Check::Pass);
        assert_eq!(w2.check(&mut dims(&["b"])), Check::Rejected);
        // The other worker may still use a value the first one admitted.
        assert_eq!(w2.check(&mut dims(&["a"])), Check::Pass);
    }

    #[test]
    fn pressure_freezes_new_values_but_not_known_ones() {
        let guard = Arc::new(Guard::new(vec![usize::MAX], CardinalityPolicy::Reject));
        let mut local = LocalGuard::new(guard.clone());
        assert_eq!(local.check(&mut dims(&["a"])), Check::Pass);
        guard.set_pressure(true);
        assert_eq!(local.check(&mut dims(&["a"])), Check::Pass);
        assert_eq!(local.check(&mut dims(&["b"])), Check::Rejected);
        guard.set_pressure(false);
        assert_eq!(local.check(&mut dims(&["b"])), Check::Pass);
    }

    #[test]
    fn the_overflow_label_is_never_counted_against_the_limit() {
        let guard = Arc::new(Guard::new(vec![1], CardinalityPolicy::overflow()));
        let mut local = LocalGuard::new(guard);
        assert_eq!(local.check(&mut dims(&["__other__"])), Check::Pass);
        assert_eq!(local.check(&mut dims(&["a"])), Check::Pass);
    }
}
