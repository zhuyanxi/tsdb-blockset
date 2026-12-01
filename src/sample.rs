//! Owned sample values.
//!
//! `tsdb-reader` hands out [`tsdb_reader::Sample`], whose value borrows the
//! decoder's scratch buffer and is only valid until the next call. A block set
//! merges samples coming from *several* blocks at once, so it has to be able to
//! hold one candidate per block; the types here are the owned form that makes
//! that possible.
//!
//! Fidelity rules:
//!
//! * a float sample, including a stale marker, is copied bit for bit;
//! * an integer histogram keeps `u64`/`i64` counts — never converted to `f64`,
//!   which would lose precision above 2^53;
//! * a float histogram keeps `f64` counts;
//! * counter-reset hints are preserved because a query engine needs them to
//!   decide resets without re-deriving them.

use tsdb_reader::{
    chunkenc::STALE_NAN_BITS, CounterResetHint, FloatHistogramSample, HistogramKind,
    IntHistogramSample, Span,
};

/// Which representation a sample uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SampleKind {
    /// A plain float sample, possibly a Prometheus stale marker.
    Float,
    /// A native histogram with integer counts.
    IntHistogram,
    /// A native histogram with float counts.
    FloatHistogram,
}

/// One decoded sample value.
#[derive(Debug, Clone, PartialEq)]
pub enum SampleValue {
    /// Float value; stale markers are `f64` values with a specific NaN payload.
    Float(f64),
    /// Native integer histogram.
    IntHistogram(IntHistogram),
    /// Native float histogram.
    FloatHistogram(FloatHistogram),
}

impl SampleValue {
    /// Which representation this is.
    pub fn kind(&self) -> SampleKind {
        match self {
            SampleValue::Float(_) => SampleKind::Float,
            SampleValue::IntHistogram(_) => SampleKind::IntHistogram,
            SampleValue::FloatHistogram(_) => SampleKind::FloatHistogram,
        }
    }

    /// Float value, if this is a float sample.
    pub fn as_float(&self) -> Option<f64> {
        match self {
            SampleValue::Float(v) => Some(*v),
            _ => None,
        }
    }

    /// True for a Prometheus stale marker.
    ///
    /// The marker is encoded differently per sample type, and all three forms
    /// are recognised here:
    ///
    /// * float: the reserved NaN payload `0x7ff0000000000002`;
    /// * integer histogram: no observations and a `NaN` sum, which is what
    ///   Prometheus writes into a histogram chunk to close a series;
    /// * float histogram: the same, with a float count.
    ///
    /// A stale marker is *data*, not an error: a query engine uses it to know
    /// that a series ended, so it must survive this layer untouched.
    pub fn is_stale(&self) -> bool {
        match self {
            SampleValue::Float(v) => v.to_bits() == STALE_NAN_BITS,
            SampleValue::IntHistogram(h) => h.count == 0 && h.sum.is_nan(),
            SampleValue::FloatHistogram(h) => h.count == 0.0 && h.sum.is_nan(),
        }
    }

    /// Histogram kind, if this is a histogram sample.
    pub fn histogram_kind(&self) -> Option<HistogramKind> {
        match self {
            SampleValue::Float(_) => None,
            SampleValue::IntHistogram(_) => Some(HistogramKind::Int),
            SampleValue::FloatHistogram(_) => Some(HistogramKind::Float),
        }
    }
}

/// One timestamped sample.
///
/// The timestamp is milliseconds since the Unix epoch, exactly as stored in the
/// block: no lookback, offset or step snapping is applied at this layer.
#[derive(Debug, Clone, PartialEq)]
pub struct Sample {
    /// Sample timestamp in milliseconds since the Unix epoch.
    pub timestamp: i64,
    /// Decoded value.
    pub value: SampleValue,
}

impl Sample {
    /// Builds a float sample.
    pub fn float(timestamp: i64, value: f64) -> Self {
        Self {
            timestamp,
            value: SampleValue::Float(value),
        }
    }

    /// True when this sample is a Prometheus stale marker.
    pub fn is_stale(&self) -> bool {
        self.value.is_stale()
    }
}

/// An owned integer histogram sample.
///
/// Counts stay exact: `count`, `zero_count`, the bucket counts and the deltas are
/// the `u64`/`i64` values stored in the chunk.
#[derive(Debug, Clone, PartialEq)]
pub struct IntHistogram {
    /// Start timestamp of the bucket interval (`0` unless ST encoding was used).
    pub st: i64,
    /// Total number of observations.
    pub count: u64,
    /// Observations in the zero bucket.
    pub zero_count: u64,
    /// Sum of observed values (always a float).
    pub sum: f64,
    /// Bucket schema.
    pub schema: i32,
    /// Width of the zero bucket.
    pub zero_threshold: f64,
    /// Runs of populated positive buckets.
    pub pos_spans: Vec<Span>,
    /// Runs of populated negative buckets.
    pub neg_spans: Vec<Span>,
    /// Absolute positive bucket counts.
    pub pos_counts: Vec<i64>,
    /// Absolute negative bucket counts.
    pub neg_counts: Vec<i64>,
    /// Positive bucket deltas as stored (needed to re-encode or to feed PromQL).
    pub pos_deltas: Vec<i64>,
    /// Negative bucket deltas as stored.
    pub neg_deltas: Vec<i64>,
    /// Custom bucket bounds for custom-bucketed histograms.
    pub custom_values: Vec<f64>,
    /// Reset hint that applied to the whole chunk.
    pub chunk_reset_hint: CounterResetHint,
    /// Reset hint for this sample.
    pub counter_reset_hint: CounterResetHint,
}

impl IntHistogram {
    /// Number of populated buckets across both signs.
    pub fn bucket_count(&self) -> usize {
        self.pos_counts.len() + self.neg_counts.len()
    }
}

impl<'a> From<&IntHistogramSample<'a>> for IntHistogram {
    fn from(sample: &IntHistogramSample<'a>) -> Self {
        Self {
            st: sample.st,
            count: sample.count,
            zero_count: sample.zero_count,
            sum: sample.sum,
            schema: sample.schema,
            zero_threshold: sample.zero_threshold,
            pos_spans: sample.pos_spans.to_vec(),
            neg_spans: sample.neg_spans.to_vec(),
            pos_counts: sample.pos_counts.to_vec(),
            neg_counts: sample.neg_counts.to_vec(),
            pos_deltas: sample.pos_deltas.to_vec(),
            neg_deltas: sample.neg_deltas.to_vec(),
            custom_values: sample.custom_values.to_vec(),
            chunk_reset_hint: sample.chunk_reset_hint,
            counter_reset_hint: sample.counter_reset_hint,
        }
    }
}

/// An owned float histogram sample.
#[derive(Debug, Clone, PartialEq)]
pub struct FloatHistogram {
    /// Start timestamp of the bucket interval (`0` unless ST encoding was used).
    pub st: i64,
    /// Total number of observations.
    pub count: f64,
    /// Observations in the zero bucket.
    pub zero_count: f64,
    /// Sum of observed values.
    pub sum: f64,
    /// Bucket schema.
    pub schema: i32,
    /// Width of the zero bucket.
    pub zero_threshold: f64,
    /// Runs of populated positive buckets.
    pub pos_spans: Vec<Span>,
    /// Runs of populated negative buckets.
    pub neg_spans: Vec<Span>,
    /// Positive bucket counts.
    pub pos_buckets: Vec<f64>,
    /// Negative bucket counts.
    pub neg_buckets: Vec<f64>,
    /// Custom bucket bounds for custom-bucketed histograms.
    pub custom_values: Vec<f64>,
    /// Reset hint that applied to the whole chunk.
    pub chunk_reset_hint: CounterResetHint,
    /// Reset hint for this sample.
    pub counter_reset_hint: CounterResetHint,
}

impl FloatHistogram {
    /// Number of populated buckets across both signs.
    pub fn bucket_count(&self) -> usize {
        self.pos_buckets.len() + self.neg_buckets.len()
    }
}

impl<'a> From<&FloatHistogramSample<'a>> for FloatHistogram {
    fn from(sample: &FloatHistogramSample<'a>) -> Self {
        Self {
            st: sample.st,
            count: sample.count,
            zero_count: sample.zero_count,
            sum: sample.sum,
            schema: sample.schema,
            zero_threshold: sample.zero_threshold,
            pos_spans: sample.pos_spans.to_vec(),
            neg_spans: sample.neg_spans.to_vec(),
            pos_buckets: sample.pos_buckets.to_vec(),
            neg_buckets: sample.neg_buckets.to_vec(),
            custom_values: sample.custom_values.to_vec(),
            chunk_reset_hint: sample.chunk_reset_hint,
            counter_reset_hint: sample.counter_reset_hint,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_markers_are_recognised_by_bit_pattern() {
        let stale = Sample::float(1, f64::from_bits(STALE_NAN_BITS));
        assert!(stale.is_stale());
        assert!(!Sample::float(1, f64::NAN).is_stale());
        assert!(!Sample::float(1, 0.0).is_stale());
    }

    #[test]
    fn histogram_stale_markers_use_the_prometheus_encoding() {
        let mut histogram = IntHistogram {
            st: 0,
            count: 0,
            zero_count: 0,
            sum: f64::NAN,
            schema: 0,
            zero_threshold: 0.0,
            pos_spans: vec![],
            neg_spans: vec![],
            pos_counts: vec![],
            neg_counts: vec![],
            pos_deltas: vec![],
            neg_deltas: vec![],
            custom_values: vec![],
            chunk_reset_hint: CounterResetHint::Unknown,
            counter_reset_hint: CounterResetHint::Unknown,
        };
        assert!(SampleValue::IntHistogram(histogram.clone()).is_stale());
        // A real (empty) histogram is not a marker.
        histogram.sum = 0.0;
        assert!(!SampleValue::IntHistogram(histogram.clone()).is_stale());
        // Neither is a histogram with observations.
        histogram.count = 1;
        histogram.sum = f64::NAN;
        assert!(!SampleValue::IntHistogram(histogram).is_stale());

        let float = FloatHistogram {
            st: 0,
            count: 0.0,
            zero_count: 0.0,
            sum: f64::NAN,
            schema: 0,
            zero_threshold: 0.0,
            pos_spans: vec![],
            neg_spans: vec![],
            pos_buckets: vec![],
            neg_buckets: vec![],
            custom_values: vec![],
            chunk_reset_hint: CounterResetHint::Unknown,
            counter_reset_hint: CounterResetHint::Unknown,
        };
        assert!(SampleValue::FloatHistogram(float).is_stale());
    }

    #[test]
    fn kinds_match_the_variant() {
        assert_eq!(SampleValue::Float(1.0).kind(), SampleKind::Float);
        let mut int = IntHistogram {
            st: 0,
            count: 1 << 60,
            zero_count: 0,
            sum: 0.0,
            schema: 0,
            zero_threshold: 0.0,
            pos_spans: vec![],
            neg_spans: vec![],
            pos_counts: vec![1 << 40],
            neg_counts: vec![],
            pos_deltas: vec![],
            neg_deltas: vec![],
            custom_values: vec![],
            chunk_reset_hint: CounterResetHint::Unknown,
            counter_reset_hint: CounterResetHint::NotCounterReset,
        };
        int.pos_spans.push(Span {
            offset: 0,
            length: 1,
        });
        let value = SampleValue::IntHistogram(int);
        assert_eq!(value.kind(), SampleKind::IntHistogram);
        assert_eq!(value.histogram_kind(), Some(HistogramKind::Int));
        assert_eq!(value.as_float(), None);
        assert!(!value.is_stale());
        if let SampleValue::IntHistogram(h) = &value {
            // Counts above 2^53 survive exactly.
            assert_eq!(h.count, 1 << 60);
            assert_eq!(h.bucket_count(), 1);
        } else {
            panic!("expected an integer histogram");
        }
    }
}
