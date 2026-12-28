//! Owned input that crosses thread boundaries.

use accreta::measures::MeasureValue;
use chrono::{DateTime, Utc};

/// One measurement, fully owned so it can move between threads.
#[derive(Debug, Clone, PartialEq)]
pub struct Observation {
    pub(crate) timestamp: DateTime<Utc>,
    pub(crate) measures: Vec<MeasureValue>,
    pub(crate) dimensions: Vec<String>,
}

impl Observation {
    /// Build an observation from anything convertible to measure values and dimension strings.
    pub fn new<M, D>(timestamp: DateTime<Utc>, measures: M, dimensions: D) -> Self
    where
        M: IntoIterator,
        M::Item: Into<MeasureValue>,
        D: IntoIterator,
        D::Item: AsRef<str>,
    {
        Self {
            timestamp,
            measures: measures.into_iter().map(Into::into).collect(),
            dimensions: dimensions
                .into_iter()
                .map(|d| d.as_ref().to_owned())
                .collect(),
        }
    }

    /// When the measurement was taken.
    pub fn timestamp(&self) -> DateTime<Utc> {
        self.timestamp
    }

    /// The dimension values, in schema order.
    pub fn dimensions(&self) -> &[String] {
        &self.dimensions
    }

    /// The measure values, in schema order.
    pub fn measures(&self) -> &[MeasureValue] {
        &self.measures
    }
}

/// A group of observations submitted together. Submitting batches, not single samples, is the
/// intended fast path: one queue operation covers the whole batch.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Batch {
    pub(crate) samples: Vec<Observation>,
}

impl Batch {
    /// An empty batch.
    pub fn new() -> Self {
        Self::default()
    }

    /// An empty batch with room for `capacity` observations.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            samples: Vec::with_capacity(capacity),
        }
    }

    /// Append one observation.
    pub fn push<M, D>(&mut self, timestamp: DateTime<Utc>, measures: M, dimensions: D)
    where
        M: IntoIterator,
        M::Item: Into<MeasureValue>,
        D: IntoIterator,
        D::Item: AsRef<str>,
    {
        self.samples
            .push(Observation::new(timestamp, measures, dimensions));
    }

    /// Number of observations.
    pub fn len(&self) -> usize {
        self.samples.len()
    }

    /// `true` when the batch holds no observations.
    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }
}

impl FromIterator<Observation> for Batch {
    fn from_iter<T: IntoIterator<Item = Observation>>(iter: T) -> Self {
        Self {
            samples: iter.into_iter().collect(),
        }
    }
}
