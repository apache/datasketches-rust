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

use std::cmp::Ordering;
use std::fmt;

use super::sorted_view::pmf_from_cdf;
use super::sorted_view::validate_rank;
use super::sorted_view::validate_split_points;
use crate::codec::BytesReader;
use crate::codec::BytesWriter;
use crate::codec::Value;
use crate::codec::assert::ensure_preamble_ints_is;
use crate::codec::assert::ensure_serial_version_is;
use crate::codec::assert::insufficient_data;
use crate::codec::family::Family;
use crate::common::SearchCriteria;
use crate::common::random::SplitMix64;
use crate::error::Error;
use crate::kll::DEFAULT_K;
use crate::kll::DEFAULT_M;
use crate::kll::MAX_K;
use crate::kll::MIN_K;
use crate::kll::capacity::level_capacity;
use crate::kll::capacity::total_capacity;
use crate::kll::serialization::FLAG_EMPTY;
use crate::kll::serialization::FLAG_LEVEL_ZERO_SORTED;
use crate::kll::serialization::FLAG_SINGLE_ITEM;
use crate::kll::serialization::MAX_NUM_LEVELS;
use crate::kll::serialization::PREAMBLE_INTS_FULL;
use crate::kll::serialization::PREAMBLE_INTS_SHORT;
use crate::kll::serialization::SERIAL_VERSION_1;
use crate::kll::serialization::SERIAL_VERSION_2;
use crate::kll::sorted_view::SortedView;
use crate::kll::sorted_view::build_sorted_view;

/// KLL sketch for estimating quantiles and ranks.
///
/// See the [kll module level documentation](crate::kll) for more.
#[derive(Clone)]
pub struct KllSketch<T> {
    k: u16,
    rng: SplitMix64,
    min_k: u16,
    n: u64,
    num_retained: usize,
    capacity: usize,
    is_level_zero_sorted: bool,
    levels: Vec<Vec<T>>,
    min_item: Option<T>,
    max_item: Option<T>,
}

impl<T> KllSketch<T> {
    /// Sets the seed for this sketch's compaction random number generator.
    ///
    /// By default, each sketch draws its seed from a thread-local stream.
    /// With the same crate version, toolchain, and platform, identically
    /// configured sketches with the same seed replay the same compaction
    /// choices for the same sequence of operations and inputs. During
    /// `merge`, the generator belongs to `self`.
    ///
    /// `Clone` copies the generator state. Reseed independent clones to avoid
    /// correlated compaction choices. Derive a distinct seed for each partition
    /// you plan to merge. Avoid predictable seeds for adversarial inputs.
    ///
    /// The generator state is not serialized.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::kll::KllSketch;
    ///
    /// let make = || KllSketch::<i64>::default().with_random_seed(42);
    /// let (mut a, mut b) = (make(), make());
    /// for i in 0..1000 {
    ///     a.update(i);
    ///     b.update(i);
    /// }
    /// assert_eq!(a.serialize(), b.serialize());
    /// ```
    pub fn with_random_seed(mut self, seed: u64) -> Self {
        self.rng = SplitMix64::from_seed(seed);
        self
    }
}

impl<T: fmt::Debug> fmt::Debug for KllSketch<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KllSketch")
            .field("k", &self.k)
            .field("min_k", &self.min_k)
            .field("total_weight", &self.n)
            .field("is_empty", &(self.n == 0))
            .field("is_estimation_mode", &(self.levels.len() > 1))
            .field("num_levels", &self.levels.len())
            .field("num_retained", &self.num_retained)
            .field("min_item", &self.min_item)
            .field("max_item", &self.max_item)
            .finish()
    }
}

impl<T: Clone + Ord> Default for KllSketch<T> {
    fn default() -> Self {
        Self::make(DEFAULT_K, DEFAULT_K, 0, vec![Vec::new()], None, None, false)
    }
}

impl<T: Clone + Ord> KllSketch<T> {
    /// Creates a new sketch with the given value of k.
    ///
    /// # Errors
    ///
    /// Returns an error if `k` is outside `8..=65535`.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::kll::KllSketch;
    ///
    /// let sketch = KllSketch::<i64>::new(200).unwrap();
    /// assert_eq!(sketch.k(), 200);
    /// ```
    pub fn new(k: u16) -> Result<Self, Error> {
        if !(MIN_K..=MAX_K).contains(&k) {
            return Err(Error::invalid_argument(format!(
                "k must be in [{MIN_K}, {MAX_K}], got {k}"
            )));
        }
        Ok(Self::make(k, k, 0, vec![Vec::new()], None, None, false))
    }

    /// Returns parameter k used to configure this sketch.
    pub fn k(&self) -> u16 {
        self.k
    }

    /// Returns the minimum k used when merging sketches.
    pub fn min_k(&self) -> u16 {
        self.min_k
    }

    /// Returns the total stream weight.
    pub fn total_weight(&self) -> u64 {
        self.n
    }

    /// Returns true if the sketch has not seen any data.
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// Returns the number of retained items.
    pub fn num_retained(&self) -> usize {
        self.num_retained
    }

    /// Returns true if the sketch is in estimation mode.
    pub fn is_estimation_mode(&self) -> bool {
        self.levels.len() > 1
    }

    /// Returns the minimum item seen by the sketch.
    ///
    /// Returns `None` if the sketch is empty.
    pub fn min_item(&self) -> Option<&T> {
        self.min_item.as_ref()
    }

    /// Returns the maximum item seen by the sketch.
    ///
    /// Returns `None` if the sketch is empty.
    pub fn max_item(&self) -> Option<&T> {
        self.max_item.as_ref()
    }

    /// Updates the sketch with a new item.
    ///
    /// # Panics
    ///
    /// Panics without modifying the sketch if the stream weight would exceed [`u64::MAX`].
    pub fn update(&mut self, item: T) {
        assert!(self.n < u64::MAX, "total stream weight overflow");
        self.update_min_max(&item);
        self.internal_update(item);
    }

    /// Updates the sketch with an item repeated `weight` times.
    ///
    /// Equivalent to calling [`update`](Self::update) `weight` times. Weights that fit in the
    /// remaining capacity are appended directly to level zero; larger weights build an exact
    /// binary-level representation and merge it in one pass. A weight of `0` is a no-op.
    ///
    /// # Panics
    ///
    /// Panics without modifying the sketch if the stream weight would exceed [`u64::MAX`].
    ///
    /// # Cross-language compatibility
    ///
    /// DataSketches Java and DataSketches C++ reject weights of `0` and weights above `2^61 - 1`.
    /// This method treats `0` as a no-op and accepts weights up to [`u64::MAX`], folding bits at or
    /// above level `60` into level `60`. DataSketches Java reads serialized stream weights as
    /// signed 64-bit integers, so keep [`total_weight`](Self::total_weight) at or below
    /// `i64::MAX as u64` when serializing sketches for Java.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::common::SearchCriteria;
    /// use datasketches::kll::KllSketch;
    ///
    /// let mut sketch = KllSketch::<i64>::new(200)?;
    /// sketch.update_with_weight(1, 3);
    /// sketch.update_with_weight(2, 1_000_000);
    /// assert_eq!(sketch.total_weight(), 1_000_003);
    /// assert_eq!(
    ///     sketch.rank(&1, SearchCriteria::Inclusive),
    ///     Some(3.0 / 1_000_003.0)
    /// );
    /// # Ok::<(), datasketches::error::Error>(())
    /// ```
    pub fn update_with_weight(&mut self, item: T, weight: u64) {
        if weight == 0 {
            return;
        }
        if weight == 1 {
            self.update(item);
            return;
        }
        let final_n = self
            .n
            .checked_add(weight)
            .expect("total stream weight overflow");

        let free_capacity = self.capacity - self.num_retained;
        if weight <= free_capacity as u64 {
            let count = weight as usize;
            self.levels[0].reserve(count);
            self.update_min_max(&item);
            for _ in 1..count {
                self.levels[0].push(item.clone());
            }
            self.levels[0].push(item);
            self.n = final_n;
            self.num_retained += count;
            self.is_level_zero_sorted = false;
        } else {
            self.merge_weighted(item, weight, final_n);
        }
    }

    /// Resets this sketch to its empty state while retaining its configuration.
    pub fn reset(&mut self) {
        self.min_k = self.k;
        self.n = 0;
        self.num_retained = 0;
        self.capacity = total_capacity(self.k, 1) as usize;
        self.is_level_zero_sorted = false;
        self.levels.clear();
        self.levels.push(Vec::new());
        self.min_item = None;
        self.max_item = None;
    }

    /// Merges another sketch into this one.
    ///
    /// # Panics
    ///
    /// Panics without modifying the sketch if the combined stream weight would exceed [`u64::MAX`].
    pub fn merge(&mut self, other: &KllSketch<T>) {
        if other.is_empty() {
            return;
        }
        let final_n = self
            .n
            .checked_add(other.n)
            .expect("total stream weight overflow");

        self.update_min_max_from_other(other);

        // Peers scan levels[0]..levels[1] in reverse insertion order for unsorted
        // level zero. Match the reversal used in serialization and deserialization.
        if other.is_level_zero_sorted {
            for item in &other.levels[0] {
                self.internal_update(item.clone());
            }
        } else {
            for item in other.levels[0].iter().rev() {
                self.internal_update(item.clone());
            }
        }

        if other.levels.len() >= 2 {
            self.merge_higher_levels(other);
        }

        self.n = final_n;
        if other.is_estimation_mode() {
            self.min_k = self.min_k.min(other.min_k);
        }

        debug_assert_eq!(
            self.levels_weight(),
            self.n,
            "total weight does not match n"
        );
    }

    /// Returns the normalized rank of the given item.
    ///
    /// Returns `None` if the sketch is empty.
    pub fn rank(&self, item: &T, criteria: SearchCriteria) -> Option<f64> {
        if self.is_empty() {
            return None;
        }
        let mut rank_weight = if let [items] = self.levels.as_slice() {
            // Keep a direct scan to preserve query latency for small exact sketches.
            count_rank_linear(items, item, criteria) as u64
        } else {
            let mut weight = 0u64;
            for (level, items) in self.levels.iter().enumerate() {
                // Higher levels are always sorted; level zero may be an unsorted update buffer.
                let is_sorted = level > 0 || self.is_level_zero_sorted;
                let count = if is_sorted {
                    count_rank_sorted(items, item, criteria)
                } else {
                    count_rank_linear(items, item, criteria)
                };
                weight += (count as u64) << level;
            }
            weight
        };

        // Reconcile with the unit-weight extrema included in `SortedView`: interior weights cancel
        // out, so only the all-above (`0`) and all-below (`self.n`) boundaries can change by 1.
        if rank_weight == 0 {
            if matches_search_criteria(self.min_item.as_ref().unwrap(), item, criteria) {
                rank_weight = 1;
            }
        } else if rank_weight == self.n
            && !matches_search_criteria(self.max_item.as_ref().unwrap(), item, criteria)
        {
            rank_weight = self.n - 1;
        }

        Some(rank_weight as f64 / self.n as f64)
    }

    /// Returns the quantile for the given normalized rank.
    ///
    /// Ranks `0.0` and `1.0` return the exact minimum and maximum items of the stream. Returns
    /// `Ok(None)` if the sketch is empty.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if `rank` is NaN or outside `[0.0, 1.0]`, even if the sketch is
    /// empty.
    pub fn quantile(&self, rank: f64, criteria: SearchCriteria) -> Result<Option<T>, Error> {
        validate_rank(rank)?;
        if self.is_empty() {
            return Ok(None);
        }
        if rank == 0.0 {
            return Ok(Some(self.min_item.as_ref().unwrap().clone()));
        }
        if rank == 1.0 {
            return Ok(Some(self.max_item.as_ref().unwrap().clone()));
        }
        Ok(self.sorted_view().quantile_at_valid_rank(rank, criteria))
    }

    /// Returns approximate quantiles for the given normalized ranks.
    ///
    /// Ranks `0.0` and `1.0` return the exact minimum and maximum items of the stream. Returns
    /// `Ok(None)` if the sketch is empty. Otherwise, an empty `ranks` slice returns
    /// `Ok(Some(vec![]))`.
    ///
    /// The sorted view is built once for the whole batch.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if any rank is NaN or outside `[0.0, 1.0]`, even if the sketch is
    /// empty.
    pub fn quantiles(
        &self,
        ranks: &[f64],
        criteria: SearchCriteria,
    ) -> Result<Option<Vec<T>>, Error> {
        ranks.iter().copied().try_for_each(validate_rank)?;
        if self.is_empty() {
            return Ok(None);
        }
        if ranks.is_empty() {
            return Ok(Some(Vec::new()));
        }
        Ok(Some(
            self.sorted_view().quantiles_at_valid_ranks(ranks, criteria),
        ))
    }

    /// Returns the approximate CDF for the given split points.
    ///
    /// Returns `Ok(None)` if the sketch is empty. Otherwise, an empty `split_points` slice returns
    /// `Ok(Some(vec![1.0]))`.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if the split points are not strictly increasing, even if the
    /// sketch is empty.
    pub fn cdf(
        &self,
        split_points: &[T],
        criteria: SearchCriteria,
    ) -> Result<Option<Vec<f64>>, Error> {
        validate_split_points(split_points)?;
        if self.is_empty() {
            return Ok(None);
        }
        if split_points.is_empty() {
            return Ok(Some(vec![1.0]));
        }
        Ok(Some(
            self.sorted_view()
                .cdf_at_valid_split_points(split_points, criteria),
        ))
    }

    /// Returns the approximate PMF for the given split points.
    ///
    /// Returns `Ok(None)` if the sketch is empty. Otherwise, an empty `split_points` slice returns
    /// `Ok(Some(vec![1.0]))`.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if the split points are not strictly increasing, even if the
    /// sketch is empty.
    pub fn pmf(
        &self,
        split_points: &[T],
        criteria: SearchCriteria,
    ) -> Result<Option<Vec<f64>>, Error> {
        Ok(self.cdf(split_points, criteria)?.map(pmf_from_cdf))
    }

    /// Returns an owned, sorted snapshot of the current sketch state.
    ///
    /// The view can be reused for repeated queries while this sketch continues to receive updates.
    pub fn sorted_view(&self) -> SortedView<T> {
        build_sorted_view(
            &self.levels,
            self.is_level_zero_sorted,
            self.min_item.as_ref().zip(self.max_item.as_ref()),
        )
    }

    /// Returns the maximum difference between the two estimated cumulative distributions.
    ///
    /// The Kolmogorov–Smirnov statistic is between `0.0` and `1.0`. Returns `None` if either
    /// sketch is empty. Compares the sorted weighted views in a single merge pass.
    pub fn ks_delta(&self, other: &Self) -> Option<f64> {
        if self.is_empty() || other.is_empty() {
            return None;
        }
        let left = self.sorted_view();
        let right = other.sorted_view();
        crate::common::kolmogorov_smirnov::delta(
            left.cumulative_weights(),
            right.cumulative_weights(),
            left.total_weight(),
            right.total_weight(),
        )
    }

    /// Returns the approximate Kolmogorov–Smirnov rejection threshold.
    ///
    /// The threshold uses the retained sample counts and both normalized rank errors.
    /// Returns `Ok(None)` if either sketch is empty.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` unless `p_value` is strictly between `0.0` and `1.0`,
    /// even when either sketch is empty.
    pub fn ks_threshold(&self, other: &Self, p_value: f64) -> Result<Option<f64>, Error> {
        crate::common::kolmogorov_smirnov::threshold(
            self.num_retained(),
            other.num_retained(),
            self.normalized_rank_error(),
            other.normalized_rank_error(),
            p_value,
        )
    }

    /// Returns whether the approximate Kolmogorov–Smirnov test rejects equal distributions.
    ///
    /// Returns `Ok(false)` if either sketch is empty or the statistic does not exceed the
    /// approximate threshold. Failure to reject does not establish equality.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` unless `p_value` is strictly between `0.0` and `1.0`.
    pub fn ks_test(&self, other: &Self, p_value: f64) -> Result<bool, Error> {
        let Some(threshold) = self.ks_threshold(other, p_value)? else {
            return Ok(false);
        };
        Ok(threshold < 1.0 && self.ks_delta(other).is_some_and(|delta| delta > threshold))
    }

    /// Returns the normalized single-sided rank error for the configured k.
    pub fn normalized_rank_error(&self) -> f64 {
        normalized_rank_error(self.min_k, false)
    }

    /// Returns the normalized double-sided rank error for PMF queries for the configured k.
    pub fn normalized_pmf_error(&self) -> f64 {
        normalized_rank_error(self.min_k, true)
    }

    /// Returns an estimate of the sketch's memory usage in bytes.
    pub fn estimated_size(&self) -> usize {
        self.levels.capacity() * size_of::<Vec<T>>()
            + self
                .levels
                .iter()
                .map(|level| level.capacity() * size_of::<T>())
                .sum::<usize>()
    }
}

impl<T: Value> KllSketch<T> {
    /// Serializes this sketch into bytes in compact form.
    ///
    /// The serialized data can be read by other DataSketches implementations when both
    /// sides use the same [`Value`] item encoding and ordering.
    ///
    /// # Panics
    ///
    /// Panics if encoding an item exceeds a length limit of its [`Value`] implementation
    /// (for example, a `String` longer than `u32::MAX` bytes).
    pub fn serialize(&self) -> Vec<u8> {
        let is_empty = self.n == 0;
        let is_single_item = self.n == 1;
        let (preamble_ints, num_offsets, num_values) = if is_empty || is_single_item {
            (PREAMBLE_INTS_SHORT, 0, self.num_retained)
        } else {
            (PREAMBLE_INTS_FULL, self.levels.len(), self.num_retained + 2)
        };
        let fixed_bytes = (usize::from(preamble_ints) + num_offsets) * 4;
        let mut bytes = BytesWriter::with_capacity_for::<T>(fixed_bytes, num_values);

        let serial_version = if is_single_item {
            SERIAL_VERSION_2
        } else {
            SERIAL_VERSION_1
        };

        let flags = (if is_empty { FLAG_EMPTY } else { 0 })
            | (if self.is_level_zero_sorted {
                FLAG_LEVEL_ZERO_SORTED
            } else {
                0
            })
            | (if is_single_item { FLAG_SINGLE_ITEM } else { 0 });

        bytes.write_u8(preamble_ints);
        bytes.write_u8(serial_version);
        bytes.write_u8(Family::KLL.id);
        bytes.write_u8(flags);
        bytes.write_u16_le(self.k);
        bytes.write_u8(DEFAULT_M);
        bytes.write_u8(0);

        if is_empty {
            return bytes.into_bytes();
        }

        if !is_single_item {
            bytes.write_u64_le(self.n);
            bytes.write_u16_le(self.min_k);
            bytes.write_u8(self.levels.len() as u8);
            bytes.write_u8(0);

            // The offsets index a full buffer whose free space precedes level zero.
            let mut offset = self
                .capacity
                .checked_sub(self.num_retained)
                .expect("KLL retained item count exceeds capacity");
            for level in &self.levels {
                bytes.write_u32_le(offset as u32);
                offset += level.len();
            }
            self.min_item.as_ref().unwrap().encode(&mut bytes);
            self.max_item.as_ref().unwrap().encode(&mut bytes);
        }

        for (level_index, level) in self.levels.iter().enumerate() {
            if level_index == 0 && !self.is_level_zero_sorted {
                for item in level.iter().rev() {
                    item.encode(&mut bytes);
                }
            } else {
                for item in level {
                    item.encode(&mut bytes);
                }
            }
        }

        bytes.into_bytes()
    }
}

fn decode<T: Clone + Ord + Value>(cursor: &mut BytesReader<'_>) -> Result<KllSketch<T>, Error> {
    let preamble_ints = cursor
        .read_u8()
        .map_err(insufficient_data("preamble_ints"))?;
    let serial_version = cursor
        .read_u8()
        .map_err(insufficient_data("serial_version"))?;
    let family_id = cursor.read_u8().map_err(insufficient_data("family_id"))?;
    let flags = cursor.read_u8().map_err(insufficient_data("flags"))?;
    let k = cursor.read_u16_le().map_err(insufficient_data("k"))?;
    let m = cursor.read_u8().map_err(insufficient_data("m"))?;
    let _unused = cursor.read_u8().map_err(insufficient_data("unused"))?;

    if m != DEFAULT_M {
        return Err(Error::deserial(format!(
            "invalid m: expected {DEFAULT_M}, got {m}"
        )));
    }
    Family::KLL.validate_id(family_id)?;
    let is_empty = (flags & FLAG_EMPTY) != 0;
    let is_single_item = (flags & FLAG_SINGLE_ITEM) != 0;
    let is_level_zero_sorted = (flags & FLAG_LEVEL_ZERO_SORTED) != 0;
    if is_empty && is_single_item {
        return Err(Error::deserial(
            "empty and single-item flags must not both be set",
        ));
    }
    let expected_preamble_ints = if is_empty || is_single_item {
        PREAMBLE_INTS_SHORT
    } else {
        PREAMBLE_INTS_FULL
    };
    ensure_preamble_ints_is(expected_preamble_ints, preamble_ints)?;
    let expected_version = if is_single_item {
        SERIAL_VERSION_2
    } else {
        SERIAL_VERSION_1
    };
    ensure_serial_version_is(expected_version, serial_version)?;

    if !(MIN_K..=MAX_K).contains(&k) {
        return Err(Error::deserial(format!(
            "k must be in [{MIN_K}, {MAX_K}], got {k}"
        )));
    }

    if is_empty {
        return Ok(KllSketch::make(
            k,
            k,
            0,
            vec![Vec::new()],
            None,
            None,
            is_level_zero_sorted,
        ));
    }

    let (n, min_k, num_levels) = if is_single_item {
        (1u64, k, 1usize)
    } else {
        let n = cursor.read_u64_le().map_err(insufficient_data("n"))?;
        let min_k = cursor.read_u16_le().map_err(insufficient_data("min_k"))?;
        let num_levels = cursor.read_u8().map_err(insufficient_data("num_levels"))?;
        let _unused = cursor.read_u8().map_err(insufficient_data("unused2"))?;
        (n, min_k, num_levels as usize)
    };

    if !(1..=MAX_NUM_LEVELS).contains(&num_levels) {
        return Err(Error::deserial(format!(
            "num_levels must be in [1, {MAX_NUM_LEVELS}], got {num_levels}"
        )));
    }
    if !is_single_item && n < 2 {
        return Err(Error::deserial(format!(
            "full sketch n must be at least 2, got {n}"
        )));
    }
    if min_k < MIN_K || min_k > k {
        return Err(Error::deserial(format!(
            "min_k must be in [{MIN_K}, {k}], got {min_k}"
        )));
    }

    let capacity = total_capacity(k, num_levels);
    let mut level_offsets = Vec::with_capacity(num_levels + 1);
    if !is_single_item {
        for _ in 0..num_levels {
            let offset = cursor.read_u32_le().map_err(insufficient_data("levels"))?;
            level_offsets.push(offset);
        }
    } else {
        level_offsets.push(capacity - 1);
    }
    level_offsets.push(capacity);

    if level_offsets[0] > capacity {
        return Err(Error::deserial(format!(
            "first level offset must not exceed capacity {capacity}, got {}",
            level_offsets[0]
        )));
    }
    for (index, window) in level_offsets.windows(2).enumerate() {
        if window[1] < window[0] {
            return Err(Error::deserial(format!(
                "level offsets must be nondecreasing: offset[{index}] is {}, offset[{}] is {}",
                window[0],
                index + 1,
                window[1]
            )));
        }
    }

    let min_item = if is_single_item {
        None
    } else {
        Some(T::decode(cursor).map_err(|error| error.with_context("KLL item", "minimum"))?)
    };
    let max_item = if is_single_item {
        None
    } else {
        Some(T::decode(cursor).map_err(|error| error.with_context("KLL item", "maximum"))?)
    };

    let mut levels = Vec::with_capacity(num_levels);
    for level in 0..num_levels {
        let size = (level_offsets[level + 1] - level_offsets[level]) as usize;
        let items = cursor
            .read_values::<T>(size)
            .map_err(|error| error.with_context("KLL level", level))?;
        levels.push(items);
    }
    if !is_level_zero_sorted {
        levels[0].reverse();
    }

    let mut sketch = KllSketch::make(
        k,
        min_k,
        n,
        levels,
        min_item,
        max_item,
        is_level_zero_sorted,
    );

    if is_single_item {
        if let Some(item) = sketch.levels[0].first().cloned() {
            sketch.min_item = Some(item.clone());
            sketch.max_item = Some(item);
        }
    }

    sketch.validate_deserialized_state()?;

    Ok(sketch)
}

impl<T: Clone + Ord + Value> KllSketch<T> {
    /// Deserializes a sketch from bytes in compact form.
    ///
    /// The input slice must contain exactly one serialized image. Use [`Self::deserialize_frame`]
    /// to decode a single frame from a concatenated or padded buffer.
    ///
    /// Also accepts data serialized by other DataSketches implementations when both
    /// sides use the same [`Value`] item encoding and ordering.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the image is
    /// truncated, malformed, violates the sketch's invariants, or contains trailing bytes. Item
    /// values must be totally ordered. Errors from [`Value::decode`] are propagated.
    pub fn deserialize(bytes: &[u8]) -> Result<Self, Error> {
        BytesReader::decode_complete(bytes, "KLL", decode)
    }

    /// Deserializes one self-delimiting sketch frame from the front of `bytes`, returning the
    /// decoded sketch and the remaining unread bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the leading
    /// frame is truncated, malformed, or violates the sketch's invariants. Errors from
    /// [`Value::decode`] are propagated.
    pub fn deserialize_frame(bytes: &[u8]) -> Result<(Self, &[u8]), Error> {
        BytesReader::decode_frame(bytes, decode)
    }
}

impl<T: Clone + Ord> KllSketch<T> {
    fn make(
        k: u16,
        min_k: u16,
        n: u64,
        levels: Vec<Vec<T>>,
        min_item: Option<T>,
        max_item: Option<T>,
        is_level_zero_sorted: bool,
    ) -> Self {
        let num_retained = levels.iter().map(Vec::len).sum();
        let capacity = total_capacity(k, levels.len()) as usize;
        Self {
            k,
            rng: SplitMix64::from_thread_rng(),
            min_k,
            n,
            num_retained,
            capacity,
            is_level_zero_sorted,
            levels,
            min_item,
            max_item,
        }
    }

    fn update_min_max(&mut self, item: &T) {
        match self.min_item.as_ref() {
            None => {
                self.min_item = Some(item.clone());
                self.max_item = Some(item.clone());
            }
            Some(min) => {
                if item.cmp(min) == Ordering::Less {
                    self.min_item = Some(item.clone());
                }
                if let Some(max) = &self.max_item {
                    if max.cmp(item) == Ordering::Less {
                        self.max_item = Some(item.clone());
                    }
                }
            }
        }
    }

    fn update_min_max_from_other(&mut self, other: &KllSketch<T>) {
        match (&self.min_item, &self.max_item) {
            (None, None) => {
                self.min_item = other.min_item.clone();
                self.max_item = other.max_item.clone();
            }
            (Some(min), Some(max)) => {
                if let Some(other_min) = &other.min_item {
                    if other_min.cmp(min) == Ordering::Less {
                        self.min_item = Some(other_min.clone());
                    }
                }
                if let Some(other_max) = &other.max_item {
                    if max.cmp(other_max) == Ordering::Less {
                        self.max_item = Some(other_max.clone());
                    }
                }
            }
            _ => {
                self.min_item = other.min_item.clone();
                self.max_item = other.max_item.clone();
            }
        }
    }

    fn internal_update(&mut self, item: T) {
        if self.num_retained >= self.capacity {
            self.compress_while_updating();
        }
        // Both update and merge check the final stream weight before modifying the sketch.
        self.n += 1;
        self.num_retained += 1;
        self.is_level_zero_sorted = false;
        self.levels[0].push(item);
    }

    fn compress_while_updating(&mut self) {
        let level = self.find_level_to_compact();
        let adds_level = level + 1 == self.levels.len();
        if adds_level {
            self.levels.push(Vec::new());
        }

        let current = std::mem::take(&mut self.levels[level]);
        let mut above = std::mem::take(&mut self.levels[level + 1]);
        let use_up = above.is_empty();
        let (leftover, promoted) = compact_level(
            current,
            level,
            self.is_level_zero_sorted,
            self.rng.random_bit(),
            use_up,
        );
        if above.is_empty() {
            above = promoted;
        } else {
            above = merge_sorted_vec(promoted, above);
        }
        self.levels[level + 1] = above;

        let mut new_level = Vec::new();
        if let Some(item) = leftover {
            new_level.push(item);
        }
        self.levels[level] = new_level;
        self.num_retained = self.levels.iter().map(Vec::len).sum();
        if adds_level {
            // Total capacity depends only on `k` and the number of levels.
            self.capacity = total_capacity(self.k, self.levels.len()) as usize;
        }
        debug_assert_eq!(
            self.capacity,
            total_capacity(self.k, self.levels.len()) as usize
        );
    }

    fn find_level_to_compact(&self) -> usize {
        let num_levels = self.levels.len();
        for level in 0..num_levels {
            let pop = self.levels[level].len() as u32;
            let cap = level_capacity(self.k, num_levels, level);
            if pop >= cap {
                return level;
            }
        }
        panic!(
            "KLL sketch has {}/{} retained items but no level reached its compaction capacity (k {}, levels {num_levels})",
            self.num_retained, self.capacity, self.k
        );
    }

    fn merge_higher_levels(&mut self, other: &KllSketch<T>) {
        let provisional_levels = self.levels.len().max(other.levels.len());
        let mut work_levels = std::mem::take(&mut self.levels);
        work_levels.resize_with(provisional_levels, Vec::new);

        for (work_level, other_level) in work_levels.iter_mut().zip(&other.levels).skip(1) {
            merge_slice_into_level(work_level, other_level);
        }

        self.levels = general_compress(
            work_levels,
            self.k,
            self.is_level_zero_sorted,
            &mut self.rng,
        );
        self.refresh_capacity_state();
    }

    fn merge_weighted(&mut self, item: T, weight: u64, final_n: u64) {
        debug_assert!(weight >= 2);
        self.update_min_max(&item);
        if weight & 1 != 0 {
            self.internal_update(item.clone());
        }

        // An item at level `h` carries weight `2^h`, so `(weight >> h) & 1` copies at each level
        // form an exact representation of `weight` copies. Bits at or above `MAX_NUM_LEVELS - 1`
        // fold into `weight >> (MAX_NUM_LEVELS - 1)` (at most 15) copies at the top level.
        let num_levels = ((u64::BITS - weight.leading_zeros()) as usize).min(MAX_NUM_LEVELS);
        let top_level = num_levels - 1;
        let provisional_levels = self.levels.len().max(num_levels);
        self.levels.resize_with(provisional_levels, Vec::new);

        for (level, items) in self.levels.iter_mut().enumerate().take(top_level).skip(1) {
            if (weight >> level) & 1 != 0 {
                let pos = items.partition_point(|v| v < &item);
                items.insert(pos, item.clone());
            }
        }

        let top_count = (weight >> top_level) as usize;
        let items = &mut self.levels[top_level];
        let pos = items.partition_point(|v| v < &item);
        items.splice(pos..pos, std::iter::repeat_n(item, top_count));

        self.refresh_capacity_state();
        if self.num_retained >= self.capacity {
            self.levels = general_compress(
                std::mem::take(&mut self.levels),
                self.k,
                self.is_level_zero_sorted,
                &mut self.rng,
            );
            self.refresh_capacity_state();
        }
        self.n = final_n;

        debug_assert_eq!(
            self.levels_weight(),
            self.n,
            "total weight does not match n"
        );
    }

    fn refresh_capacity_state(&mut self) {
        self.num_retained = self.levels.iter().map(Vec::len).sum();
        self.capacity = total_capacity(self.k, self.levels.len()) as usize;
    }

    fn levels_weight(&self) -> u64 {
        self.levels
            .iter()
            .enumerate()
            .map(|(level, items)| (items.len() as u64) << level)
            .sum()
    }

    fn validate_deserialized_state(&self) -> Result<(), Error> {
        let min_item = self
            .min_item
            .as_ref()
            .ok_or_else(|| Error::deserial("non-empty sketch must have a minimum item"))?;
        let max_item = self
            .max_item
            .as_ref()
            .ok_or_else(|| Error::deserial("non-empty sketch must have a maximum item"))?;

        if min_item.cmp(max_item) == Ordering::Greater {
            return Err(Error::deserial(
                "minimum item must not be greater than maximum item",
            ));
        }

        let mut total_weight = 0u64;
        let mut level_weight = 1u64;
        for (level_index, level) in self.levels.iter().enumerate() {
            let level_total = level_weight
                .checked_mul(level.len() as u64)
                .ok_or_else(|| {
                    Error::deserial(format!(
                        "sample weight overflows u64 at level {level_index}: weight {level_weight}, retained items {}",
                        level.len()
                    ))
                })?;
            total_weight = total_weight
                .checked_add(level_total)
                .ok_or_else(|| {
                    Error::deserial(format!(
                        "total sample weight overflows u64 at level {level_index}: accumulated {total_weight}, level contribution {level_total}"
                    ))
                })?;

            let must_be_sorted = level_index > 0 || self.is_level_zero_sorted;
            if must_be_sorted {
                for (item_index, pair) in level.windows(2).enumerate() {
                    if pair[0].cmp(&pair[1]) == Ordering::Greater {
                        return Err(Error::deserial(format!(
                            "level {level_index} must be sorted: item at index {item_index} is greater than item at index {}",
                            item_index + 1
                        )));
                    }
                }
            }

            // A sorted level lies within its first and last items; fall back to the full scan
            // for unsorted level zero or to locate the first out-of-bounds item.
            let within_bounds = if must_be_sorted {
                let first = level.first().map(|item| item.cmp(min_item));
                let last = level.last().map(|item| item.cmp(max_item));
                if self.levels.len() == 1
                    && (first != Some(Ordering::Equal) || last != Some(Ordering::Equal))
                {
                    return Err(Error::deserial(
                        "exact sketch must retain both the minimum and maximum items",
                    ));
                }
                first != Some(Ordering::Less) && last != Some(Ordering::Greater)
            } else {
                false
            };
            if !within_bounds {
                let mut has_min = false;
                let mut has_max = false;
                for (item_index, item) in level.iter().enumerate() {
                    let cmp_min = item.cmp(min_item);
                    let cmp_max = item.cmp(max_item);
                    if cmp_min == Ordering::Less || cmp_max == Ordering::Greater {
                        return Err(Error::deserial(format!(
                            "retained item at level {level_index}, index {item_index} is outside the serialized minimum and maximum"
                        )));
                    }
                    has_min |= cmp_min == Ordering::Equal;
                    has_max |= cmp_max == Ordering::Equal;
                }
                if self.levels.len() == 1 && !(has_min && has_max) {
                    return Err(Error::deserial(
                        "exact sketch must retain both the minimum and maximum items",
                    ));
                }
            }

            if level_index + 1 < self.levels.len() {
                level_weight = level_weight
                    .checked_mul(2)
                    .ok_or_else(|| {
                        Error::deserial(format!(
                            "level weight overflows u64 after level {level_index}: current weight {level_weight}"
                        ))
                    })?;
            }
        }

        if total_weight != self.n {
            return Err(Error::deserial(format!(
                "total sample weight {total_weight} does not match n {}",
                self.n
            )));
        }

        Ok(())
    }
}

fn matches_search_criteria<T: Ord>(retained: &T, item: &T, criteria: SearchCriteria) -> bool {
    match criteria {
        SearchCriteria::Inclusive => retained <= item,
        SearchCriteria::Exclusive => retained < item,
    }
}

fn count_rank_linear<T: Ord>(items: &[T], item: &T, criteria: SearchCriteria) -> usize {
    items
        .iter()
        .filter(|retained| matches_search_criteria(*retained, item, criteria))
        .count()
}

fn count_rank_sorted<T: Ord>(items: &[T], item: &T, criteria: SearchCriteria) -> usize {
    items.partition_point(|retained| matches_search_criteria(retained, item, criteria))
}

fn normalized_rank_error(k: u16, pmf: bool) -> f64 {
    let k = k as f64;
    if pmf {
        2.446 / k.powf(0.9433)
    } else {
        2.296 / k.powf(0.9723)
    }
}

fn compact_level<T: Ord>(
    mut items: Vec<T>,
    level: usize,
    is_level_zero_sorted: bool,
    offset: bool,
    use_up: bool,
) -> (Option<T>, Vec<T>) {
    let odd = items.len() % 2 == 1;
    let level_zero_needs_sorting = level == 0 && !is_level_zero_sorted;
    let leftover = if odd && level_zero_needs_sorting {
        items.pop()
    } else {
        None
    };
    if level_zero_needs_sorting {
        items.sort_unstable();
    }

    let mut items = items.into_iter();
    let leftover = if odd && !level_zero_needs_sorting {
        items.next()
    } else {
        leftover
    };
    let promoted = downsample(items, offset, use_up);
    (leftover, promoted)
}

fn downsample<T, I: ExactSizeIterator<Item = T>>(items: I, offset: bool, use_up: bool) -> Vec<T> {
    let len = items.len();
    debug_assert!(
        len % 2 == 0,
        "KLL compaction requires an even item count, got {len}"
    );
    let offset = usize::from(offset);
    let parity = if use_up {
        (len - 1 - offset) % 2
    } else {
        offset
    };

    items
        .enumerate()
        .filter_map(|(idx, item)| if idx % 2 == parity { Some(item) } else { None })
        .collect()
}

fn merge_slice_into_level<T: Clone + Ord>(target: &mut Vec<T>, right: &[T]) {
    if right.is_empty() {
        return;
    }
    let left = std::mem::take(target);
    if left.is_empty() {
        *target = right.to_vec();
        return;
    }

    let mut merged = Vec::with_capacity(left.len() + right.len());
    let mut left_iter = left.into_iter().peekable();
    let mut right_index = 0;

    while let Some(l) = left_iter.peek() {
        let Some(r) = right.get(right_index) else {
            break;
        };
        if l.cmp(r) == Ordering::Less {
            merged.push(left_iter.next().unwrap());
        } else {
            merged.push(r.clone());
            right_index += 1;
        }
    }
    merged.extend(left_iter);
    merged.extend_from_slice(&right[right_index..]);
    *target = merged;
}

fn merge_sorted_vec<T: Ord>(left: Vec<T>, right: Vec<T>) -> Vec<T> {
    let mut merged = Vec::with_capacity(left.len() + right.len());
    let mut left_iter = left.into_iter().peekable();
    let mut right_iter = right.into_iter().peekable();

    while let (Some(l), Some(r)) = (left_iter.peek(), right_iter.peek()) {
        if l.cmp(r) == Ordering::Less {
            merged.push(left_iter.next().unwrap());
        } else {
            merged.push(right_iter.next().unwrap());
        }
    }
    merged.extend(left_iter);
    merged.extend(right_iter);
    merged
}

fn general_compress<T: Ord>(
    mut levels_in: Vec<Vec<T>>,
    k: u16,
    is_level_zero_sorted: bool,
    rng: &mut SplitMix64,
) -> Vec<Vec<T>> {
    let mut current_num_levels = levels_in.len();
    let mut current_item_count: usize = levels_in.iter().map(|level| level.len()).sum();
    let mut target_item_count = total_capacity(k, current_num_levels) as usize;
    let mut levels_out = Vec::with_capacity(current_num_levels + 1);

    let mut current_level = 0usize;
    while current_level < current_num_levels {
        if current_level + 1 >= levels_in.len() {
            levels_in.push(Vec::new());
        }

        let raw_pop = levels_in[current_level].len();
        let cap = level_capacity(k, current_num_levels, current_level) as usize;

        if current_item_count < target_item_count || raw_pop < cap {
            levels_out.push(std::mem::take(&mut levels_in[current_level]));
        } else {
            let current = std::mem::take(&mut levels_in[current_level]);
            let mut above = std::mem::take(&mut levels_in[current_level + 1]);
            let use_up = above.is_empty();
            let (leftover, promoted) = compact_level(
                current,
                current_level,
                is_level_zero_sorted,
                rng.random_bit(),
                use_up,
            );
            let promoted_len = promoted.len();
            if above.is_empty() {
                above = promoted;
            } else {
                above = merge_sorted_vec(promoted, above);
            }
            levels_in[current_level + 1] = above;

            let mut out_level = Vec::new();
            if let Some(item) = leftover {
                out_level.push(item);
            }
            levels_out.push(out_level);

            current_item_count = current_item_count.saturating_sub(promoted_len);

            if current_level == current_num_levels - 1 {
                current_num_levels += 1;
                target_item_count += level_capacity(k, current_num_levels, 0) as usize;
                if levels_in.len() < current_num_levels + 1 {
                    levels_in.resize_with(current_num_levels + 1, Vec::new);
                }
            }
        }
        current_level += 1;
    }

    levels_out.truncate(current_num_levels);
    levels_out
}
