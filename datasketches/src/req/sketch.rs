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

//! Generic REQ sketch implementation.

use std::fmt;

use crate::codec::BytesReader;
use crate::codec::BytesWriter;
use crate::codec::Value;
use crate::codec::assert::insufficient_data;
use crate::codec::family::Family;
use crate::common::NumStdDev;
use crate::common::SearchCriteria;
use crate::common::random::SplitMix64;
use crate::error::Error;
use crate::req::DEFAULT_K;
use crate::req::INITIAL_SECTIONS_PER_COMPACTOR;
use crate::req::MAX_K;
use crate::req::MIN_K;
use crate::req::RankAccuracy;
use crate::req::compactor::Compactor;
use crate::req::iter::ReqSketchIterator;
use crate::req::serialization::FLAG_IS_EMPTY;
use crate::req::serialization::FLAG_IS_HIGH_RANK;
use crate::req::serialization::FLAG_IS_LEVEL_ZERO_SORTED;
use crate::req::serialization::FLAG_RAW_ITEMS;
use crate::req::serialization::PREAMBLE_INTS_ESTIMATION;
use crate::req::serialization::PREAMBLE_INTS_EXACT;
use crate::req::serialization::RAW_ITEMS_THRESHOLD;
use crate::req::serialization::SERIAL_VERSION;
use crate::req::serialization::check_preamble_ints;
use crate::req::serialization::check_serial_version;
use crate::req::sorted_view::SortedView;

/// A Relative Error Quantiles sketch for approximate quantile estimation.
///
/// See the [module level documentation](super) for item ordering and floating-point requirements.
#[derive(Clone)]
pub struct ReqSketch<T> {
    k: u16,
    rng: SplitMix64,
    rank_accuracy: RankAccuracy,
    n: u64,
    max_nom_size: usize,
    num_retained: usize,
    compactors: Vec<Compactor<T>>,
    promotion_buf: Vec<T>,
    min_item: Option<T>,
    max_item: Option<T>,
}

impl<T> ReqSketch<T> {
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
    /// The generator state is not serialized. A compactor's alternating coin is
    /// also omitted, so resuming after an odd number of compactions in that
    /// compactor can differ from continuing in memory.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::req::ReqSketch;
    ///
    /// let make = || ReqSketch::<i64>::default().with_random_seed(42);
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

impl<T: fmt::Debug> fmt::Debug for ReqSketch<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReqSketch")
            .field("k", &self.k)
            .field("rank_accuracy", &self.rank_accuracy)
            .field("total_weight", &self.n)
            .field("is_empty", &(self.n == 0))
            .field("is_estimation_mode", &(self.compactors.len() > 1))
            .field("num_levels", &self.compactors.len())
            .field("num_retained", &self.num_retained)
            .field("min_item", &self.min_item)
            .field("max_item", &self.max_item)
            .finish()
    }
}

impl<T> Default for ReqSketch<T>
where
    T: Clone + Ord,
{
    fn default() -> Self {
        Self::make(DEFAULT_K, RankAccuracy::HighRank)
    }
}

impl<T> ReqSketch<T>
where
    T: Clone + Ord,
{
    /// Creates a sketch with the given `k` and rank-accuracy mode.
    ///
    /// Larger `k` improves accuracy at the cost of retained memory.
    ///
    /// # Errors
    ///
    /// Returns an error if `k` is odd or outside `[4, 1024]`.
    pub fn new(k: u16, rank_accuracy: RankAccuracy) -> Result<Self, Error> {
        if !(MIN_K..=MAX_K).contains(&k) {
            return Err(Error::invalid_argument(format!(
                "k must be in [{MIN_K}, {MAX_K}], got {k}"
            )));
        }
        if k % 2 != 0 {
            return Err(Error::invalid_argument(format!("k must be even, got {k}")));
        }
        Ok(Self::make(k, rank_accuracy))
    }

    /// Returns the configured `k` parameter.
    pub fn k(&self) -> u16 {
        self.k
    }

    /// Returns the configured rank accuracy.
    pub fn rank_accuracy(&self) -> RankAccuracy {
        self.rank_accuracy
    }

    /// Returns the total stream weight.
    pub fn total_weight(&self) -> u64 {
        self.n
    }

    /// Returns true if the sketch has observed no items.
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// Returns true if compaction has occurred.
    pub fn is_estimation_mode(&self) -> bool {
        self.compactors.len() > 1
    }

    /// Returns the number of items currently stored across all compactors.
    pub fn num_retained(&self) -> usize {
        self.num_retained
    }

    /// Returns the smallest item ever observed, or `None` if empty.
    pub fn min_item(&self) -> Option<&T> {
        self.min_item.as_ref()
    }

    /// Returns the largest item ever observed, or `None` if empty.
    pub fn max_item(&self) -> Option<&T> {
        self.max_item.as_ref()
    }

    /// Returns an estimate of the sketch's memory usage in bytes.
    pub fn estimated_size(&self) -> usize {
        self.compactors.capacity() * size_of::<Compactor<T>>()
            + self
                .compactors
                .iter()
                .map(Compactor::estimated_size)
                .sum::<usize>()
            + self.promotion_buf.capacity() * size_of::<T>()
    }

    /// Updates the sketch with a new item.
    ///
    /// # Panics
    ///
    /// Panics without modifying the sketch if the stream weight would exceed `u64::MAX`.
    pub fn update(&mut self, item: T) {
        self.n = self.n.checked_add(1).expect("total stream weight overflow");
        match &mut self.min_item {
            None => self.min_item = Some(item.clone()),
            Some(cur) if item.cmp(cur).is_lt() => *cur = item.clone(),
            _ => {}
        }
        match &mut self.max_item {
            None => self.max_item = Some(item.clone()),
            Some(cur) if item.cmp(cur).is_gt() => *cur = item.clone(),
            _ => {}
        }

        self.compactors[0].append(item);
        self.num_retained += 1;

        if self.num_retained >= self.max_nom_size {
            self.compress();
        }
    }

    /// Resets the sketch to the empty state.
    pub fn reset(&mut self) {
        self.n = 0;
        self.num_retained = 0;
        self.max_nom_size = 0;
        self.min_item = None;
        self.max_item = None;
        self.compactors.clear();
        self.grow();
    }

    /// Returns an iterator over `(item, weight)` pairs.
    pub fn iter(&self) -> ReqSketchIterator<'_, T> {
        ReqSketchIterator::new(&self.compactors)
    }

    /// Returns the approximate rank of `item` in `[0.0, 1.0]`.
    ///
    /// Computed directly from the retained items in a single `O(retained)` pass, without building
    /// a sorted view. The result is identical to [`SortedView::rank`] on [`Self::sorted_view`].
    ///
    /// Returns `None` if the sketch is empty.
    pub fn rank(&self, item: &T, criteria: SearchCriteria) -> Option<f64> {
        if self.is_empty() {
            return None;
        }
        let inclusive = matches!(criteria, SearchCriteria::Inclusive);
        let weight: u64 = self
            .compactors
            .iter()
            .map(|c| c.count_below(item, inclusive) as u64 * c.weight())
            .sum();
        Some(weight as f64 / self.n as f64)
    }

    /// Returns the approximate quantile at the given normalized rank.
    ///
    /// Ranks `0.0` and `1.0` return the exact minimum and maximum items of the stream. Returns
    /// `Ok(None)` if the sketch is empty.
    ///
    /// For ranks strictly between `0.0` and `1.0`, builds a transient [`SortedView`].
    /// For repeated queries at those ranks, take one snapshot with [`Self::sorted_view`].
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
        self.sorted_view().quantile(rank, criteria)
    }

    /// Returns approximate quantiles for the given normalized ranks.
    ///
    /// Ranks `0.0` and `1.0` return the exact minimum and maximum items of the stream. Returns
    /// `Ok(None)` if the sketch is empty. Otherwise, an empty `ranks` slice returns
    /// `Ok(Some(vec![]))`.
    ///
    /// The sorted view is built once and shared across all ranks.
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
        // Reject invalid ranks before paying for the view build.
        for &r in ranks {
            validate_rank(r)?;
        }
        if self.is_empty() {
            return Ok(None);
        }
        let view = self.sorted_view();
        let quantiles = ranks
            .iter()
            .map(|&r| {
                view.quantile(r, criteria)
                    .map(|quantile| quantile.expect("checked non-empty view"))
            })
            .collect::<Result<_, _>>()?;
        Ok(Some(quantiles))
    }

    /// Returns the Probability Mass Function over the given split points.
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
        self.sorted_view().pmf(split_points, criteria)
    }

    /// Returns the Cumulative Distribution Function over the given split points.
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
        self.sorted_view().cdf(split_points, criteria)
    }

    /// Returns an owned, sorted snapshot of the sketch's current state.
    ///
    /// An empty sketch yields an empty view. The view can be queried or sent to other threads
    /// while the sketch receives updates, preserving the state captured when it was created.
    ///
    /// Building the view costs `O(retained · log retained)`; rank and quantile queries
    /// then take `O(log retained)`. Prefer reusing one view for repeated quantile
    /// queries at ranks strictly between `0.0` and `1.0`, or repeated [`Self::pmf`]/[`Self::cdf`]
    /// queries.
    pub fn sorted_view(&self) -> SortedView<T> {
        let mut weighted_items = Vec::with_capacity(self.num_retained);
        for compactor in &self.compactors {
            let weight = compactor.weight();
            for item in compactor.iter() {
                weighted_items.push((item.clone(), weight));
            }
        }
        SortedView::new(weighted_items, self.min_item.clone(), self.max_item.clone())
    }

    /// Merges another sketch into this one.
    ///
    /// # Errors
    ///
    /// Returns an error without modifying the sketch if the two sketches have different
    /// `rank_accuracy` or their combined stream weight exceeds `u64::MAX`.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::common::NonNanFloat;
    /// use datasketches::req::ReqSketch;
    ///
    /// let mut first = ReqSketch::default();
    /// first.update(NonNanFloat::<f64>::new(1.0)?);
    ///
    /// let mut second = ReqSketch::default();
    /// second.update(NonNanFloat::<f64>::new(2.0)?);
    ///
    /// let mut combined = ReqSketch::default();
    /// combined.merge(&first).unwrap();
    /// combined.merge(&second).unwrap();
    ///
    /// assert_eq!(combined.total_weight(), 2);
    /// # Ok::<(), datasketches::error::Error>(())
    /// ```
    pub fn merge(&mut self, other: &Self) -> Result<(), Error> {
        if self.rank_accuracy != other.rank_accuracy {
            return Err(Error::invalid_argument(format!(
                "cannot merge REQ sketches with different rank_accuracy: expected {:?}, got {:?}",
                self.rank_accuracy, other.rank_accuracy
            )));
        }

        if other.is_empty() {
            return Ok(());
        }

        self.n = self.n.checked_add(other.n).ok_or_else(|| {
            Error::invalid_argument(format!(
                "combined stream weight exceeds {}: left {}, right {}",
                u64::MAX,
                self.n,
                other.n
            ))
        })?;

        if let Some(m) = &other.min_item {
            match &self.min_item {
                None => self.min_item = Some(m.clone()),
                Some(cur) if m.cmp(cur).is_lt() => self.min_item = Some(m.clone()),
                _ => {}
            }
        }
        if let Some(m) = &other.max_item {
            match &self.max_item {
                None => self.max_item = Some(m.clone()),
                Some(cur) if m.cmp(cur).is_gt() => self.max_item = Some(m.clone()),
                _ => {}
            }
        }

        while self.compactors.len() < other.compactors.len() {
            self.grow();
        }

        for (i, other_c) in other.compactors.iter().enumerate() {
            self.compactors[i].merge(other_c);
        }

        self.update_max_nom_size();
        self.update_num_retained();

        if self.num_retained >= self.max_nom_size {
            self.compress();
        }

        Ok(())
    }

    /// Returns the lower bound for the normalized `rank` at the requested confidence level.
    ///
    /// In exact mode, including an empty sketch, the bound equals `rank`.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if `rank` is NaN or outside `[0.0, 1.0]`, even if the sketch is
    /// empty.
    pub fn rank_lower_bound(&self, rank: f64, num_std_dev: NumStdDev) -> Result<f64, Error> {
        validate_rank(rank)?;
        Ok(self.compute_rank_lower_bound(
            self.k,
            self.compactors.len() as u8,
            rank,
            num_std_dev.as_u8(),
            self.n,
            matches!(self.rank_accuracy, RankAccuracy::HighRank),
        ))
    }

    /// Returns the upper bound for the normalized `rank` at the requested confidence level.
    ///
    /// In exact mode, including an empty sketch, the bound equals `rank`.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if `rank` is NaN or outside `[0.0, 1.0]`, even if the sketch is
    /// empty.
    pub fn rank_upper_bound(&self, rank: f64, num_std_dev: NumStdDev) -> Result<f64, Error> {
        validate_rank(rank)?;
        Ok(self.compute_rank_upper_bound(
            self.k,
            self.compactors.len() as u8,
            rank,
            num_std_dev.as_u8(),
            self.n,
            matches!(self.rank_accuracy, RankAccuracy::HighRank),
        ))
    }

    const FIXED_RSE_FACTOR: f64 = 0.084;
    fn relative_rse_factor() -> f64 {
        (0.0512 / INITIAL_SECTIONS_PER_COMPACTOR as f64).sqrt()
    }

    fn compute_rank_lower_bound(
        &self,
        k: u16,
        num_levels: u8,
        rank: f64,
        num_std_dev: u8,
        n: u64,
        hra: bool,
    ) -> f64 {
        if self.is_exact_rank_threshold(k, num_levels, rank, n, hra) {
            return rank;
        }
        let relative = Self::relative_rse_factor() / k as f64 * if hra { 1.0 - rank } else { rank };
        let fixed = Self::FIXED_RSE_FACTOR / k as f64;
        let lb_rel = rank - num_std_dev as f64 * relative;
        let lb_fix = rank - num_std_dev as f64 * fixed;
        lb_rel.max(lb_fix).max(0.0)
    }

    fn compute_rank_upper_bound(
        &self,
        k: u16,
        num_levels: u8,
        rank: f64,
        num_std_dev: u8,
        n: u64,
        hra: bool,
    ) -> f64 {
        if self.is_exact_rank_threshold(k, num_levels, rank, n, hra) {
            return rank;
        }
        let relative = Self::relative_rse_factor() / k as f64 * if hra { 1.0 - rank } else { rank };
        let fixed = Self::FIXED_RSE_FACTOR / k as f64;
        let ub_rel = rank + num_std_dev as f64 * relative;
        let ub_fix = rank + num_std_dev as f64 * fixed;
        ub_rel.min(ub_fix).min(1.0)
    }

    fn is_exact_rank_threshold(
        &self,
        k: u16,
        num_levels: u8,
        rank: f64,
        n: u64,
        hra: bool,
    ) -> bool {
        let base_cap = k as u64 * INITIAL_SECTIONS_PER_COMPACTOR as u64;
        if num_levels == 1 || n <= base_cap {
            return true;
        }
        let exact_rank_thresh = base_cap as f64 / n as f64;
        if hra {
            rank >= 1.0 - exact_rank_thresh
        } else {
            rank <= exact_rank_thresh
        }
    }
}

impl<T> ReqSketch<T> {
    fn flags_byte(&self) -> u8 {
        let mut flags = 0u8;
        if self.n == 0 {
            flags |= FLAG_IS_EMPTY;
        }
        if matches!(self.rank_accuracy, RankAccuracy::HighRank) {
            flags |= FLAG_IS_HIGH_RANK;
        }
        if self.is_raw_items() {
            flags |= FLAG_RAW_ITEMS;
        }
        if self.compactors[0].is_sorted() {
            flags |= FLAG_IS_LEVEL_ZERO_SORTED;
        }
        flags
    }

    fn is_raw_items(&self) -> bool {
        self.n <= RAW_ITEMS_THRESHOLD && self.compactors.len() == 1
    }
}

impl<T: Value> ReqSketch<T> {
    /// Serializes this sketch into bytes in the REQ wire format.
    ///
    /// The serialized data can be read by other DataSketches implementations when both
    /// sides use the same [`Value`] item encoding and ordering.
    ///
    /// # Panics
    ///
    /// Panics if encoding an item exceeds a length limit of its [`Value`] implementation
    /// (for example, a `String` longer than `u32::MAX` bytes).
    pub fn serialize(&self) -> Vec<u8> {
        let is_estimation_mode = self.compactors.len() > 1;
        let (preamble_ints, num_values) = if is_estimation_mode {
            (PREAMBLE_INTS_ESTIMATION, self.num_retained + 2)
        } else {
            (PREAMBLE_INTS_EXACT, self.num_retained)
        };
        let num_levels = if self.n == 0 {
            0
        } else {
            self.compactors.len()
        };
        // Each compactor has a 20-byte header, omitted entirely in raw mode.
        let compactor_bytes = if self.is_raw_items() {
            0
        } else {
            num_levels * 20
        };
        let fixed_bytes = usize::from(preamble_ints) * 4 + compactor_bytes;
        let mut out = BytesWriter::with_capacity_for::<T>(fixed_bytes, num_values);
        out.write_u8(preamble_ints);
        out.write_u8(SERIAL_VERSION);
        out.write_u8(Family::REQ.id);
        out.write_u8(self.flags_byte());
        out.write_u16_le(self.k);
        out.write_u8(num_levels as u8);
        let num_raw_items = if self.is_raw_items() { self.n as u8 } else { 0 };
        out.write_u8(num_raw_items);

        if self.n == 0 {
            return out.into_bytes();
        }

        if is_estimation_mode {
            out.write_u64_le(self.n);
            self.min_item.as_ref().unwrap().encode(&mut out);
            self.max_item.as_ref().unwrap().encode(&mut out);
        }

        if self.is_raw_items() {
            for item in self.compactors[0].iter() {
                item.encode(&mut out);
            }
        } else {
            for c in &self.compactors {
                c.serialize_into(&mut out);
            }
        }

        out.into_bytes()
    }
}

impl<T> ReqSketch<T>
where
    T: Clone + Ord,
{
    /// Deserializes a sketch from bytes in the REQ wire format.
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
    /// truncated, malformed, violates the sketch's invariants, or contains trailing bytes. The
    /// serialized REQ state must be internally consistent. Errors from
    /// [`Value::decode`] are propagated.
    pub fn deserialize(bytes: &[u8]) -> Result<Self, Error>
    where
        T: Value,
    {
        BytesReader::decode_complete(bytes, "REQ", Self::decode)
    }

    /// Deserializes one self-delimiting sketch frame from the front of `bytes`, returning the
    /// decoded sketch and the remaining unread bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the leading
    /// frame is truncated, malformed, or violates the sketch's invariants. Errors from
    /// [`Value::decode`] are propagated.
    pub fn deserialize_frame(bytes: &[u8]) -> Result<(Self, &[u8]), Error>
    where
        T: Value,
    {
        BytesReader::decode_frame(bytes, Self::decode)
    }

    fn decode(cursor: &mut BytesReader<'_>) -> Result<Self, Error>
    where
        T: Value,
    {
        let preamble_ints = cursor
            .read_u8()
            .map_err(insufficient_data("preamble_ints"))?;
        let serial_version = cursor
            .read_u8()
            .map_err(insufficient_data("serial_version"))?;
        let family_id = cursor.read_u8().map_err(insufficient_data("family_id"))?;
        let flags = cursor.read_u8().map_err(insufficient_data("flags"))?;
        let k = cursor.read_u16_le().map_err(insufficient_data("k"))?;
        let num_levels = cursor.read_u8().map_err(insufficient_data("num_levels"))?;
        let num_raw_items = cursor
            .read_u8()
            .map_err(insufficient_data("num_raw_items"))?;

        check_preamble_ints(preamble_ints, num_levels)?;
        check_serial_version(serial_version)?;
        Family::REQ.validate_id(family_id)?;

        let is_empty = flags & FLAG_IS_EMPTY != 0;
        let hra = flags & FLAG_IS_HIGH_RANK != 0;
        let raw_items = flags & FLAG_RAW_ITEMS != 0;
        let is_level_zero_sorted = flags & FLAG_IS_LEVEL_ZERO_SORTED != 0;

        let rank_accuracy = if hra {
            RankAccuracy::HighRank
        } else {
            RankAccuracy::LowRank
        };

        if !(MIN_K..=MAX_K).contains(&k) {
            return Err(Error::deserial(format!(
                "k must be in [{MIN_K}, {MAX_K}], got {k}"
            )));
        }
        if k % 2 != 0 {
            return Err(Error::deserial(format!("k must be even, got {k}")));
        }

        if is_empty {
            if num_levels != 0 {
                return Err(Error::deserial(format!(
                    "empty REQ sketch must have 0 levels, got {num_levels}"
                )));
            }
            if num_raw_items != 0 {
                return Err(Error::deserial(format!(
                    "empty REQ sketch must have 0 raw items, got {num_raw_items}"
                )));
            }
            return Ok(Self::make(k, rank_accuracy));
        }

        if num_levels == 0 {
            return Err(Error::deserial(
                "non-empty REQ sketch must have at least one level",
            ));
        }
        if num_levels > 64 {
            return Err(Error::deserial(
                "REQ sketch cannot have more than 64 levels",
            ));
        }

        if raw_items {
            if num_levels != 1 {
                return Err(Error::deserial(format!(
                    "raw-items REQ sketch must have exactly 1 level, got {num_levels}"
                )));
            }
            if num_raw_items == 0 || num_raw_items as u64 > RAW_ITEMS_THRESHOLD {
                return Err(Error::deserial(format!(
                    "raw-items REQ sketch must contain 1..={RAW_ITEMS_THRESHOLD} items, got {num_raw_items}"
                )));
            }
        } else if num_raw_items != 0 {
            return Err(Error::deserial(format!(
                "non-raw REQ sketch must have 0 raw items, got {num_raw_items}"
            )));
        }

        let mut min_item: Option<T> = None;
        let mut max_item: Option<T> = None;
        let mut n: u64 = 1;

        if num_levels > 1 {
            n = cursor.read_u64_le().map_err(insufficient_data("n"))?;
            min_item = Some(T::decode(cursor)?);
            max_item = Some(T::decode(cursor)?);
            let min = min_item.as_ref().unwrap();
            let max = max_item.as_ref().unwrap();
            if min > max {
                return Err(Error::deserial(
                    "REQ sketch min item is greater than max item",
                ));
            }
        }

        let mut compactors: Vec<Compactor<T>> = Vec::with_capacity(num_levels as usize);

        if raw_items {
            // Single compactor at level 0; items follow directly.
            let items = cursor.read_values::<T>(num_raw_items as usize)?;
            let c =
                Compactor::<T>::raw_items_compactor(k, rank_accuracy, items, is_level_zero_sorted);
            compactors.push(c);
        } else {
            let mut retained_so_far = 0usize;
            let mut nom_cap_so_far = 0usize;
            let mut remaining_n = (num_levels > 1).then_some(n);
            let overflow = || Error::deserial("REQ compactor totals overflow");
            for i in 0..num_levels {
                let level_sorted = i > 0 || is_level_zero_sorted;
                let c = Compactor::<T>::deserialize(
                    cursor,
                    k,
                    i,
                    rank_accuracy,
                    level_sorted,
                    num_levels - 1 - i,
                    nom_cap_so_far,
                    retained_so_far,
                    remaining_n,
                )?;
                retained_so_far = retained_so_far
                    .checked_add(c.num_items())
                    .ok_or_else(overflow)?;
                nom_cap_so_far = nom_cap_so_far
                    .checked_add(c.nominal_capacity())
                    .ok_or_else(overflow)?;
                if let Some(rem) = &mut remaining_n {
                    let weight = (c.num_items() as u64)
                        .checked_mul(c.weight())
                        .ok_or_else(overflow)?;
                    *rem = rem.checked_sub(weight).ok_or_else(overflow)?;
                }
                compactors.push(c);
            }
        }

        if num_levels == 1 {
            // Recover n / min / max from level 0 (these aren't in the preamble for exact mode).
            let level0 = &compactors[0];
            n = u64::try_from(level0.num_items())
                .map_err(|_| Error::deserial("REQ level 0 item count overflows u64"))?;
            let mut iter = level0.iter();
            if let Some(first) = iter.next() {
                let mut mn = first.clone();
                let mut mx = first.clone();
                for x in iter {
                    if x < &mn {
                        mn = x.clone();
                    }
                    if x > &mx {
                        mx = x.clone();
                    }
                }
                min_item = Some(mn);
                max_item = Some(mx);
            }
        }

        if n == 0 {
            return Err(Error::deserial("non-empty REQ sketch contains no items"));
        }
        let (Some(min), Some(max)) = (&min_item, &max_item) else {
            return Err(Error::deserial("non-empty REQ sketch contains no items"));
        };
        if compactors
            .iter()
            .flat_map(Compactor::iter)
            .any(|item| item < min || item > max)
        {
            return Err(Error::deserial(
                "REQ retained item falls outside the min/max range",
            ));
        }

        let expected_raw_items = num_levels == 1 && n <= RAW_ITEMS_THRESHOLD;
        if raw_items != expected_raw_items {
            return Err(Error::deserial(
                "REQ sketch RAW_ITEMS flag is inconsistent with num_levels and n",
            ));
        }

        let (retained_count, nominal_capacity, weighted_count) = compactors
            .iter()
            .try_fold(
                (0usize, 0usize, 0u64),
                |(retained, capacity, weighted), compactor| {
                    let level_items = u64::try_from(compactor.num_items()).ok()?;
                    Some((
                        retained.checked_add(compactor.num_items())?,
                        capacity.checked_add(compactor.nominal_capacity())?,
                        weighted.checked_add(level_items.checked_mul(compactor.weight())?)?,
                    ))
                },
            )
            .ok_or_else(|| Error::deserial("REQ compactor totals overflow"))?;
        if weighted_count != n {
            return Err(Error::deserial(format!(
                "REQ retained weighted count {weighted_count} does not match n {n}"
            )));
        }
        if retained_count >= nominal_capacity {
            return Err(Error::deserial(
                "REQ retained count reaches or exceeds sketch capacity",
            ));
        }
        let mut sketch = Self::make(k, rank_accuracy);
        sketch.n = n;
        sketch.min_item = min_item;
        sketch.max_item = max_item;
        sketch.compactors = compactors;
        sketch.max_nom_size = nominal_capacity;
        sketch.num_retained = retained_count;
        Ok(sketch)
    }

    fn make(k: u16, rank_accuracy: RankAccuracy) -> Self {
        debug_assert!(
            (MIN_K..=MAX_K).contains(&k),
            "k must be in [{MIN_K}, {MAX_K}], got {k}"
        );
        debug_assert_eq!(k % 2, 0, "k must be even, got {k}");
        let mut sketch = Self {
            k,
            rng: SplitMix64::from_thread_rng(),
            rank_accuracy,
            n: 0,
            max_nom_size: 0,
            num_retained: 0,
            compactors: vec![],
            promotion_buf: Vec::with_capacity(usize::from(k)),
            min_item: None,
            max_item: None,
        };
        // Keep a level-0 compactor, as in datasketches-cpp, so is_raw_items() and flags_byte()
        // produce the same empty encoding as datasketches-cpp and datasketches-java.
        sketch.grow();
        sketch
    }

    fn grow(&mut self) {
        let level = self.compactors.len() as u8;
        let compactor = Compactor::new(level, self.k, self.rank_accuracy);
        self.compactors.push(compactor);
        self.update_max_nom_size();
    }

    fn compress(&mut self) {
        let mut h = 0;
        while h < self.compactors.len() {
            if self.compactors[h].num_items() >= self.compactors[h].nominal_capacity() {
                if h + 1 >= self.compactors.len() {
                    self.grow();
                }
                self.compactors[h].compact_into(&mut self.promotion_buf, &mut self.rng);
                if !self.promotion_buf.is_empty() {
                    self.compactors[h + 1].sort();
                    self.compactors[h + 1].merge_sorted(&self.promotion_buf);
                }
            }
            h += 1;
        }
        self.update_max_nom_size();
        self.update_num_retained();
    }

    fn update_max_nom_size(&mut self) {
        self.max_nom_size = self.compactors.iter().map(|c| c.nominal_capacity()).sum();
    }

    fn update_num_retained(&mut self) {
        self.num_retained = self.compactors.iter().map(|c| c.num_items()).sum();
    }
}

fn validate_rank(rank: f64) -> Result<(), Error> {
    if !(0.0..=1.0).contains(&rank) {
        return Err(Error::invalid_argument(format!(
            "rank {rank} must be in [0, 1]"
        )));
    }
    Ok(())
}
