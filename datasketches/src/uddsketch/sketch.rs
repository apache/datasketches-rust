// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::fmt;

use crate::codec::BytesReader;
use crate::error::Error;
use crate::uddsketch::DEFAULT_ALPHA;
use crate::uddsketch::DEFAULT_MAX_BUCKETS;
use crate::uddsketch::MAX_MAX_BUCKETS;
use crate::uddsketch::MIN_ALPHA;
use crate::uddsketch::MIN_MAX_BUCKETS;
use crate::uddsketch::mapping::Mapping;
use crate::uddsketch::serialization::deserialize_sketch;
use crate::uddsketch::serialization::serialize_sketch;
use crate::uddsketch::store::BucketStore;
use crate::uddsketch::store::key_at_rank_in_slice;
use crate::uddsketch::store::seek_back;
use crate::uddsketch::store::seek_front;

/// Uniform DDSketch (`UDDSketch`) for reproducible quantile estimation with a relative value error
/// bound.
///
/// See the [module-level documentation](crate::uddsketch) for algorithm details and reproducibility
/// guarantees.
#[derive(Clone)]
pub struct UddSketch {
    max_buckets: u32,
    mapping: Mapping,
    num_collapses: u8,
    total_weight: u64,
    zero_weight: u64,
    min: f64,
    max: f64,
    neg: BucketStore,
    pos: BucketStore,
}

impl fmt::Debug for UddSketch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UddSketch")
            .field("max_buckets", &self.max_buckets)
            .field("initial_alpha", &self.initial_alpha())
            .field("alpha", &self.alpha())
            .field("num_collapses", &self.num_collapses)
            .field("is_empty", &self.is_empty())
            .field("total_weight", &self.total_weight)
            .field("zero_weight", &self.zero_weight)
            .field("num_retained", &self.num_retained())
            .field("min_value", &self.min_value())
            .field("max_value", &self.max_value())
            .finish()
    }
}

impl Default for UddSketch {
    /// Creates a sketch with `max_buckets = 512` and `initial_alpha = 0.01`.
    fn default() -> Self {
        Self::new(DEFAULT_MAX_BUCKETS, DEFAULT_ALPHA).unwrap()
    }
}

impl UddSketch {
    /// Creates an empty sketch with the given bucket budget and initial relative accuracy target.
    ///
    /// `max_buckets` bounds the combined number of retained negative and positive buckets; exact
    /// zeros are tracked in a dedicated counter without consuming a bucket slot.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidArgument`](crate::error::ErrorKind::InvalidArgument) if `max_buckets` is
    /// outside `4..=67_108_864` (`2^26`) or `initial_alpha` is NaN or outside `[1e-12, 1.0)`.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::uddsketch::UddSketch;
    ///
    /// let sketch = UddSketch::new(512, 0.01)?;
    /// assert_eq!(sketch.max_buckets(), 512);
    /// assert_eq!(sketch.initial_alpha(), 0.01);
    /// # Ok::<(), datasketches::error::Error>(())
    /// ```
    pub fn new(max_buckets: u32, initial_alpha: f64) -> Result<Self, Error> {
        if !(MIN_MAX_BUCKETS..=MAX_MAX_BUCKETS).contains(&max_buckets) {
            return Err(Error::invalid_argument(format!(
                "max_buckets must be in [{MIN_MAX_BUCKETS}, {MAX_MAX_BUCKETS}], got {max_buckets}"
            )));
        }
        if !(MIN_ALPHA..1.0).contains(&initial_alpha) {
            return Err(Error::invalid_argument(format!(
                "initial_alpha must be in [{MIN_ALPHA}, 1.0), got {initial_alpha}"
            )));
        }

        Ok(Self::from_parts(
            max_buckets,
            Mapping::new(initial_alpha),
            0,
            0,
            0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            BucketStore::default(),
            BucketStore::default(),
        ))
    }

    /// Returns the maximum number of nonzero buckets retained by this sketch.
    pub fn max_buckets(&self) -> u32 {
        self.max_buckets
    }

    /// Returns the configured initial relative error parameter before any uniform collapses.
    pub fn initial_alpha(&self) -> f64 {
        self.mapping.initial_alpha()
    }

    /// Returns the effective algorithmic relative value error bound at the current collapse level.
    ///
    /// Equal to [`initial_alpha`](Self::initial_alpha) until a uniform collapse occurs, after which
    /// each collapse updates `alpha` via `2 * alpha / (1 + alpha^2)`. Nonzero quantile estimates
    /// satisfy `abs(estimate - value) <= sketch.alpha() * abs(value)` up to `f64` rounding and
    /// subnormal quantization near zero.
    pub fn alpha(&self) -> f64 {
        self.mapping.alpha_at_level(self.num_collapses)
    }

    /// Returns the number of uniform collapses performed on this sketch.
    pub fn num_collapses(&self) -> u8 {
        self.num_collapses
    }

    /// Returns `true` if this sketch has not observed any finite values.
    pub fn is_empty(&self) -> bool {
        self.total_weight == 0
    }

    /// Returns the total accumulated stream weight across negative, zero, and positive values.
    pub fn total_weight(&self) -> u64 {
        self.total_weight
    }

    /// Returns the accumulated stream weight of exact zero (`0.0` and `-0.0`) values.
    pub fn zero_weight(&self) -> u64 {
        self.zero_weight
    }

    /// Returns the number of nonzero buckets currently retained (`<= max_buckets()`).
    pub fn num_retained(&self) -> usize {
        self.neg.len() + self.pos.len()
    }

    /// Returns the minimum finite value seen by this sketch, or `None` if it is empty.
    pub fn min_value(&self) -> Option<f64> {
        if self.is_empty() {
            None
        } else {
            Some(self.min)
        }
    }

    /// Returns the maximum finite value seen by this sketch, or `None` if it is empty.
    pub fn max_value(&self) -> Option<f64> {
        if self.is_empty() {
            None
        } else {
            Some(self.max)
        }
    }

    /// Returns an estimate of heap memory currently allocated by this sketch in bytes.
    pub fn estimated_size(&self) -> usize {
        self.neg.estimated_size() + self.pos.estimated_size()
    }

    /// Resets this sketch to its empty state while retaining configuration and allocated capacity.
    pub fn reset(&mut self) {
        self.num_collapses = 0;
        self.total_weight = 0;
        self.zero_weight = 0;
        self.min = f64::INFINITY;
        self.max = f64::NEG_INFINITY;
        self.neg.reset();
        self.pos.reset();
    }

    /// Updates this sketch with a single observation of `value`.
    ///
    /// [`f64::NAN`], [`f64::INFINITY`], and [`f64::NEG_INFINITY`] values are ignored. Negative zero
    /// (`-0.0`) is canonicalized to `0.0`.
    ///
    /// # Panics
    ///
    /// Panics without modifying the sketch if the total stream weight would exceed [`u64::MAX`].
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::uddsketch::UddSketch;
    ///
    /// let mut sketch = UddSketch::default();
    /// sketch.update(42.0);
    /// assert_eq!(sketch.total_weight(), 1);
    /// ```
    #[inline]
    pub fn update(&mut self, value: f64) {
        self.update_with_weight(value, 1);
    }

    /// Updates this sketch with `value` repeated `weight` times.
    ///
    /// [`f64::NAN`], [`f64::INFINITY`], and [`f64::NEG_INFINITY`] values are ignored, and a
    /// `weight` of `0` is a no-op. Negative zero (`-0.0`) is canonicalized to `0.0`.
    ///
    /// # Panics
    ///
    /// Panics without modifying the sketch if the total stream weight would exceed [`u64::MAX`].
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::uddsketch::UddSketch;
    ///
    /// let mut sketch = UddSketch::default();
    /// sketch.update_with_weight(10.0, 5);
    /// assert_eq!(sketch.total_weight(), 5);
    /// ```
    pub fn update_with_weight(&mut self, value: f64, weight: u64) {
        if !value.is_finite() || weight == 0 {
            return;
        }
        let next_total = self
            .total_weight
            .checked_add(weight)
            .expect("total stream weight overflow");

        let canonical = if value == 0.0 { 0.0 } else { value };
        self.total_weight = next_total;
        self.min = self.min.min(canonical);
        self.max = self.max.max(canonical);

        if canonical == 0.0 {
            self.zero_weight += weight;
            return;
        }

        let key = self
            .mapping
            .key_at_level(canonical.abs(), self.num_collapses);
        let store = if canonical > 0.0 {
            &mut self.pos
        } else {
            &mut self.neg
        };
        store.insert(key, weight);

        self.enforce_budget();
    }

    /// Merges `other` into `self`.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidArgument`](crate::error::ErrorKind::InvalidArgument) without modifying
    /// `self` if `self` and `other` have different `max_buckets` or `initial_alpha`, or if the
    /// combined stream weight would exceed [`u64::MAX`].
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::uddsketch::UddSketch;
    ///
    /// let mut left = UddSketch::new(256, 0.01)?;
    /// let mut right = UddSketch::new(256, 0.01)?;
    /// left.update(1.0);
    /// right.update(100.0);
    /// left.merge(&right)?;
    /// assert_eq!(left.total_weight(), 2);
    /// # Ok::<(), datasketches::error::Error>(())
    /// ```
    pub fn merge(&mut self, other: &Self) -> Result<(), Error> {
        self.merge_impl::<false>(other)
    }

    /// Combines owned sketches into a single sketch.
    ///
    /// Returns `None` if the iterator contains no sketches. A nonempty iterator of empty
    /// sketches produces an empty sketch with their shared configuration.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidArgument`](crate::error::ErrorKind::InvalidArgument) if any sketches
    /// differ in `max_buckets` or `initial_alpha`, including empty sketches, or if the combined
    /// weight would exceed [`u64::MAX`].
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::uddsketch::UddSketch;
    ///
    /// let mut left = UddSketch::default();
    /// left.update(1.0);
    /// let mut right = UddSketch::default();
    /// right.update(3.0);
    /// let combined = UddSketch::merge_all([left, right])?.unwrap();
    /// assert_eq!(combined.total_weight(), 2);
    /// assert!(UddSketch::merge_all([])?.is_none());
    /// # Ok::<(), datasketches::error::Error>(())
    /// ```
    pub fn merge_all(sketches: impl IntoIterator<Item = Self>) -> Result<Option<Self>, Error> {
        // Short reductions usually finish before an index pays for itself.
        // The iterator's upper bound is only a hint for choosing a merge strategy.
        const MIN_INDEXED_PARTIALS: usize = 20;
        let mut sketches = sketches.into_iter();
        let merge = match sketches.size_hint().1 {
            Some(MIN_INDEXED_PARTIALS..) => Self::merge_impl::<true>,
            _ => Self::merge,
        };
        let Some(mut largest) = sketches.next() else {
            return Ok(None);
        };

        // Hold the largest partial back so we scan it only once even if it arrived first.
        let mut rest: Option<Self> = None;
        for mut sketch in sketches {
            if sketch.num_retained() > largest.num_retained() {
                std::mem::swap(&mut largest, &mut sketch);
            }
            if let Some(acc) = &mut rest {
                merge(acc, &sketch)?;
            } else {
                rest = Some(sketch);
            }
        }
        if let Some(mut rest) = rest {
            // Keep the accumulator's index for one more partial, but don't build
            // a fresh one on the held-back sketch for a single merge.
            if rest.num_retained() > largest.num_retained() {
                merge(&mut rest, &largest)?;
                return Ok(Some(rest));
            }
            largest.merge(&rest)?;
        }
        Ok(Some(largest))
    }

    fn merge_impl<const ALLOW_INDEX: bool>(&mut self, other: &Self) -> Result<(), Error> {
        if self.max_buckets != other.max_buckets {
            return Err(Error::invalid_argument(format!(
                "cannot merge UDDSketch instances with different max_buckets: expected {}, got {}",
                self.max_buckets, other.max_buckets
            )));
        }
        if self.initial_alpha().to_bits() != other.initial_alpha().to_bits() {
            return Err(Error::invalid_argument(format!(
                "cannot merge UDDSketch instances with different initial_alpha: expected {}, got {}",
                self.initial_alpha(),
                other.initial_alpha()
            )));
        }

        if other.is_empty() {
            return Ok(());
        }
        let next_total = self
            .total_weight
            .checked_add(other.total_weight)
            .ok_or_else(|| Error::invalid_argument("total stream weight overflow"))?;

        if self.is_empty() {
            self.num_collapses = other.num_collapses;
            self.total_weight = other.total_weight;
            self.zero_weight = other.zero_weight;
            self.min = other.min;
            self.max = other.max;
            self.neg.clone_from_store(&other.neg);
            self.pos.clone_from_store(&other.pos);
            return Ok(());
        }

        let target_level = self.num_collapses.max(other.num_collapses);
        let self_shift = target_level - self.num_collapses;
        let other_shift = target_level - other.num_collapses;

        self.neg
            .merge_collapsed::<ALLOW_INDEX>(self_shift, &other.neg, other_shift);
        self.pos
            .merge_collapsed::<ALLOW_INDEX>(self_shift, &other.pos, other_shift);
        self.num_collapses = target_level;
        self.total_weight = next_total;
        self.zero_weight += other.zero_weight;
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);

        self.enforce_budget();
        Ok(())
    }

    /// Returns the approximate lower discrete quantile for `rank` in `[0.0, 1.0]`.
    ///
    /// Selects the bucket containing zero-based sorted item `floor(rank * (total_weight - 1))`
    /// using the standard `f64` product when `total_weight <= 2^53` and exact integer significand
    /// scaling when `total_weight > 2^53`. Ranks `0.0` and `1.0` return
    /// [`min_value`](Self::min_value) and [`max_value`](Self::max_value), ranks falling within the
    /// zero bucket return `0.0`, and interior nonzero bucket estimates are clamped to
    /// `[min_value, max_value]`. Returns `Ok(None)` if the sketch is empty.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidArgument`](crate::error::ErrorKind::InvalidArgument) if `rank` is NaN or
    /// outside `[0.0, 1.0]`, even if the sketch is empty.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::uddsketch::UddSketch;
    ///
    /// let mut sketch = UddSketch::default();
    /// for v in [-10.0, 0.0, 20.0] {
    ///     sketch.update(v);
    /// }
    /// assert_eq!(sketch.quantile(0.0)?, Some(-10.0));
    /// assert_eq!(sketch.quantile(0.5)?, Some(0.0));
    /// assert_eq!(sketch.quantile(1.0)?, Some(20.0));
    /// # Ok::<(), datasketches::error::Error>(())
    /// ```
    pub fn quantile(&self, rank: f64) -> Result<Option<f64>, Error> {
        check_rank(rank)?;
        if self.is_empty() {
            return Ok(None);
        }
        Ok(Some(self.quantile_unchecked(rank)))
    }

    /// Returns approximate lower discrete quantiles for each normalized rank in `ranks`.
    ///
    /// Returns `Ok(None)` if the sketch is empty. Otherwise, an empty `ranks` slice returns
    /// `Ok(Some(vec![]))`.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidArgument`](crate::error::ErrorKind::InvalidArgument) if any rank is NaN or
    /// outside `[0.0, 1.0]`, even if the sketch is empty.
    pub fn quantiles(&self, ranks: &[f64]) -> Result<Option<Vec<f64>>, Error> {
        let mut interior = 0;
        for &rank in ranks {
            check_rank(rank)?;
            interior += usize::from(rank > 0.0 && rank < 1.0);
        }
        if self.is_empty() {
            return Ok(None);
        }
        if self.min == self.max {
            return Ok(Some(vec![self.min; ranks.len()]));
        }
        // Direct indexing and single buckets have no walk to share.
        let needs_walk =
            |store: &BucketStore| store.len() > 1 && store.total_weight() != store.len() as u64;
        if interior <= 1 || (!needs_walk(&self.neg) && !needs_walk(&self.pos)) {
            return Ok(Some(
                ranks.iter().map(|&q| self.quantile_unchecked(q)).collect(),
            ));
        }
        let mut estimates = vec![0.0; ranks.len()];
        if ranks.is_sorted() {
            let start = ranks.partition_point(|&q| q == 0.0);
            let end = start + interior;
            estimates[..start].fill(self.min);
            estimates[end..].fill(self.max);
            self.resolve_targets(
                &ranks[start..end],
                |&q| lower_quantile_index(q, self.total_weight),
                |i| i + start,
                &mut estimates,
            );
        } else {
            let mut targets = Vec::with_capacity(interior);
            let zero = self.neg.total_weight()..self.neg.total_weight() + self.zero_weight;
            for (i, &q) in ranks.iter().enumerate() {
                if q == 0.0 {
                    estimates[i] = self.min;
                } else if q == 1.0 {
                    estimates[i] = self.max;
                } else {
                    let t = lower_quantile_index(q, self.total_weight);
                    if !zero.contains(&t) {
                        targets.push((t, i));
                    }
                }
            }
            targets.sort_unstable_by_key(|&(t, _)| t);
            self.resolve_targets(&targets, |&(t, _)| t, |i| targets[i].1, &mut estimates);
        }
        Ok(Some(estimates))
    }

    /// Serializes this sketch using version 1 of the DataSketches UDDSketch binary format.
    ///
    /// See [`Self::serialize_compressed`] for a smaller representation of many weighted sketches.
    ///
    /// This format is experimental. See the [module documentation](crate::uddsketch#serialization)
    /// for format compatibility notes.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::uddsketch::UddSketch;
    ///
    /// let mut sketch = UddSketch::new(256, 0.01)?;
    /// sketch.update(3.5);
    /// let bytes = sketch.serialize();
    /// let decoded = UddSketch::deserialize(&bytes)?;
    /// assert_eq!(decoded.total_weight(), 1);
    /// # Ok::<(), datasketches::error::Error>(())
    /// ```
    pub fn serialize(&self) -> Vec<u8> {
        serialize_sketch(self, false)
    }

    /// Serializes this sketch with lossless compression of weighted bucket runs.
    ///
    /// This can reduce the size of sketches with many nearby buckets and small counts. Wide
    /// gaps or large weights can make the result slightly larger than [`Self::serialize`].
    /// Sketches without a full block of weighted buckets use the version 1 format.
    ///
    /// Readers must support version 2 of the [experimental format](crate::uddsketch#serialization).
    /// Use [`Self::serialize`] when exchanging data with version 1 readers.
    pub fn serialize_compressed(&self) -> Vec<u8> {
        serialize_sketch(self, true)
    }

    /// Deserializes a sketch written by [`Self::serialize`] or [`Self::serialize_compressed`].
    ///
    /// The input slice must contain exactly one serialized image. Use [`Self::deserialize_frame`]
    /// to decode a single frame from a concatenated or padded buffer.
    ///
    /// This format is experimental. See the [module documentation](crate::uddsketch#serialization)
    /// for format compatibility notes.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the image is
    /// truncated, malformed, violates the sketch's invariants, or contains trailing bytes. The
    /// header must be supported and buckets must satisfy ordering, count, budget, and extrema
    /// invariants.
    pub fn deserialize(bytes: &[u8]) -> Result<Self, Error> {
        BytesReader::decode_complete(bytes, "UDDSketch", deserialize_sketch)
    }

    /// Deserializes one version 1 or version 2 sketch frame from the front of `bytes`, returning
    /// the decoded sketch and the remaining unread bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the leading
    /// frame is truncated, malformed, or violates the sketch's invariants.
    pub fn deserialize_frame(bytes: &[u8]) -> Result<(Self, &[u8]), Error> {
        BytesReader::decode_frame(bytes, deserialize_sketch)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn from_parts(
        max_buckets: u32,
        mapping: Mapping,
        num_collapses: u8,
        total_weight: u64,
        zero_weight: u64,
        min: f64,
        max: f64,
        neg: BucketStore,
        pos: BucketStore,
    ) -> Self {
        Self {
            max_buckets,
            mapping,
            num_collapses,
            total_weight,
            zero_weight,
            min,
            max,
            neg,
            pos,
        }
    }

    pub(super) fn neg_store(&self) -> &BucketStore {
        &self.neg
    }

    pub(super) fn pos_store(&self) -> &BucketStore {
        &self.pos
    }

    fn enforce_budget(&mut self) {
        let budget = self.max_buckets as usize;
        while self.neg.len() + self.pos.len() > budget {
            self.neg.collapse(1);
            self.pos.collapse(1);
            self.num_collapses += 1;
        }
    }

    // A sorted caller slice can supply target indices directly. Only the unsorted
    // path needs a table of integer targets and their original output positions.
    fn resolve_targets<T>(
        &self,
        targets: &[T],
        target: impl Fn(&T) -> u64,
        index: impl Fn(usize) -> usize,
        estimates: &mut [f64],
    ) {
        let negative = self.neg.total_weight();
        let positive = negative + self.zero_weight;
        let neg_end = if negative == 0 {
            0
        } else {
            targets.partition_point(|t| target(t) < negative)
        };
        let pos_start = if self.zero_weight == 0 {
            neg_end
        } else {
            targets.partition_point(|t| target(t) < positive)
        };
        // Negatives are stored by increasing magnitude. Zero targets already have their answer.
        let neg = (0..neg_end)
            .rev()
            .map(|i| (negative - 1 - target(&targets[i]), index(i)));
        let pos = (pos_start..targets.len()).map(|i| (target(&targets[i]) - positive, index(i)));
        self.resolve_store(&self.neg, -1.0, neg, estimates);
        self.resolve_store(&self.pos, 1.0, pos, estimates);
    }

    fn resolve_store(
        &self,
        store: &BucketStore,
        sign: f64,
        targets: impl DoubleEndedIterator<Item = (u64, usize)>,
        estimates: &mut [f64],
    ) {
        let mut targets = targets.peekable();
        if targets.peek().is_none() {
            return;
        }
        let buckets = store.sorted_buckets();
        let weight = store.total_weight();
        let estimate = |key| {
            (sign * self.mapping.value_at_level(key, self.num_collapses)).clamp(self.min, self.max)
        };
        if weight == buckets.len() as u64 {
            for (target, index) in targets {
                estimates[index] = estimate(buckets[target as usize].key);
            }
            return;
        }
        // Walk each half from the same end as a scalar lookup, reusing hits in the same bucket.
        let mut value = 0.0;
        let (mut rest, mut acc) = (buckets, 0);
        while let Some((target, index)) = targets.next_if(|&(t, _)| t <= weight / 2) {
            if target >= acc {
                value = estimate(seek_front(&mut rest, &mut acc, target));
            }
            estimates[index] = value;
        }
        let (mut rest, mut rem) = (buckets, weight);
        for (target, index) in targets.rev() {
            if target < rem {
                value = estimate(seek_back(&mut rest, &mut rem, target));
            }
            estimates[index] = value;
        }
    }

    fn quantile_unchecked(&self, rank: f64) -> f64 {
        if rank == 0.0 || self.min == self.max {
            return self.min;
        }
        if rank == 1.0 {
            return self.max;
        }

        let target = lower_quantile_index(rank, self.total_weight);
        let neg_weight = self.neg.total_weight();
        if target < neg_weight {
            // Negative magnitudes are stored in ascending `abs(x)` order, which is descending
            // signed order; invert the zero-based rank within the negative partition.
            let mag_rank = neg_weight - 1 - target;
            let key = key_at_rank_in_slice(self.neg.sorted_buckets(), neg_weight, mag_rank);
            let estimate = -self.mapping.value_at_level(key, self.num_collapses);
            estimate.clamp(self.min, self.max)
        } else if target < neg_weight + self.zero_weight {
            0.0
        } else {
            let pos_rank = target - neg_weight - self.zero_weight;
            let key =
                key_at_rank_in_slice(self.pos.sorted_buckets(), self.pos.total_weight(), pos_rank);
            let estimate = self.mapping.value_at_level(key, self.num_collapses);
            estimate.clamp(self.min, self.max)
        }
    }
}

#[inline]
fn check_rank(rank: f64) -> Result<(), Error> {
    if !(0.0..=1.0).contains(&rank) {
        return Err(Error::invalid_argument(format!(
            "rank must be in [0.0, 1.0], got {rank}"
        )));
    }
    Ok(())
}

const MAX_EXACT_F64_INT: u64 = (1_u64 << 53) - 1;

/// Computes `floor(rank * (total_weight - 1))` for `rank in (0.0, 1.0)` and `total_weight >= 1`,
/// using the standard `f64` product when `total_weight - 1 <= 2^53 - 1` (matching `DdSketch`,
/// `KllSketch`, `ReqSketch`, and `TDigest`) and exact `u128` IEEE-754 significand scaling above
/// `2^53 - 1`.
fn lower_quantile_index(rank: f64, total_weight: u64) -> u64 {
    let last = total_weight - 1;
    if rank <= 0.0 || last == 0 {
        return 0;
    }
    if rank >= 1.0 {
        return last;
    }
    if last <= MAX_EXACT_F64_INT {
        return ((rank * (last as f64)).floor() as u64).min(last);
    }

    let bits = rank.to_bits();
    let biased_exp = ((bits >> 52) & 0x7ff) as u32;
    if biased_exp == 0 {
        return 0;
    }
    // A normal rank equals its 53-bit significand times 2^(biased_exp - 1075).
    let significand = (bits & 0x000f_ffff_ffff_ffff) | (1_u64 << 52);
    let product = u128::from(significand) * u128::from(last);
    let shift = 1075 - biased_exp;
    if shift >= 128 {
        0
    } else {
        ((product >> shift) as u64).min(last)
    }
}
