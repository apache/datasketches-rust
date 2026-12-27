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

//! Tuple sketch types.
//!
//! This module provides [`TupleSketch`] (mutable) and [`CompactTupleSketch`] (immutable), the Tuple
//! sketch analogues of the Theta sketch. Each retained key carries a user-defined summary.

use std::borrow::Borrow;
use std::fmt;
use std::hash::Hash;
use std::iter::FusedIterator;
use std::ops::AddAssign;
use std::slice;

use crate::codec::BytesReader;
use crate::codec::Deserializer;
use crate::codec::FrameDeserializer;
use crate::codec::SeededDeserializer;
use crate::codec::Value;
use crate::codec::assert::ensure_preamble_longs_in;
use crate::codec::assert::insufficient_data;
use crate::codec::family::Family;
use crate::common::NumStdDev;
use crate::common::ResizeFactor;
use crate::error::Error;
use crate::error::ErrorKind;
use crate::hash::DEFAULT_UPDATE_SEED;
use crate::hash::check_seed_hash;
use crate::hash::compute_seed_hash;
use crate::thetafamily::common;
use crate::thetafamily::common::constants::DEFAULT_LG_K;
use crate::thetafamily::common::constants::FLAGS_IS_EMPTY;
use crate::thetafamily::common::constants::FLAGS_IS_ORDERED;
use crate::thetafamily::common::constants::MAX_THETA;
use crate::thetafamily::entry::SketchView;
use crate::thetafamily::entry::check_retained_hash;
use crate::thetafamily::entry::hash_table::SketchHashTable;
use crate::thetafamily::entry::hash_table::SketchHashTableIter;
use crate::thetafamily::entry::read_count_and_theta;
use crate::thetafamily::entry::sketch_state::CompactSketchState;
use crate::thetafamily::entry::sketch_state::ThetaFamilySketchMetadata;
use crate::thetafamily::tuple::hash_table::TupleEntry;
use crate::thetafamily::tuple::hash_table::TupleHashTable;
use crate::thetafamily::tuple::serialization::EMPTY_SKETCH_MASK;
use crate::thetafamily::tuple::serialization::EMPTY_SKETCH_TEST;
use crate::thetafamily::tuple::serialization::SERIAL_VERSION;
use crate::thetafamily::tuple::serialization::SERIAL_VERSION_LEGACY;
use crate::thetafamily::tuple::serialization::SKETCH_TYPE;
use crate::thetafamily::tuple::serialization::SKETCH_TYPE_LEGACY;
use crate::thetafamily::tuple::serialization::serialize_compact_uncompressed;

/// Read-only view of a mutable or compact Tuple sketch.
///
/// Inspecting keys requires no `Clone` bound on `S`. Filtering and set operations that retain
/// summaries require `S: Clone` when invoked.
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "tuple")]
/// # {
/// use datasketches::tuple::TupleSketchBuilder;
///
/// let mut sketch = TupleSketchBuilder::default().build::<u64>().unwrap();
/// sketch.update("apple", 1);
/// let view = sketch.as_view();
/// assert_eq!(view.iter().next().unwrap().summary(), &1);
/// assert_eq!(view.filter(|summary| *summary > 0, true).num_retained(), 1);
/// # }
/// ```
pub struct TupleSketchView<'a, S>(TupleSketchViewState<'a, S>);

enum TupleSketchViewState<'a, S> {
    Mutable {
        table: &'a TupleHashTable<S>,
        is_empty: bool,
    },
    Compact(&'a CompactTupleSketch<S>),
}

impl<S> fmt::Debug for TupleSketchView<'_, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TupleSketchView")
            .field("seed_hash", &self.seed_hash())
            .field("is_empty", &self.is_empty())
            .field("is_ordered", &self.is_ordered())
            .field("num_retained", &self.num_retained())
            .field("theta64", &self.theta64())
            .finish()
    }
}

enum TupleSketchIter<'a, S> {
    Mutable(SketchHashTableIter<'a, TupleEntry<S>>),
    Compact(slice::Iter<'a, TupleEntry<S>>),
}

impl<'a, S> Iterator for TupleSketchIter<'a, S> {
    type Item = &'a TupleEntry<S>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Mutable(iter) => iter.next(),
            Self::Compact(iter) => iter.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Mutable(iter) => iter.size_hint(),
            Self::Compact(iter) => iter.size_hint(),
        }
    }
}

impl<S> ExactSizeIterator for TupleSketchIter<'_, S> {
    fn len(&self) -> usize {
        match self {
            Self::Mutable(iter) => iter.len(),
            Self::Compact(iter) => iter.len(),
        }
    }
}

impl<S> FusedIterator for TupleSketchIter<'_, S> {}

impl<S> Clone for TupleSketchView<'_, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> Copy for TupleSketchView<'_, S> {}

impl<S> Clone for TupleSketchViewState<'_, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> Copy for TupleSketchViewState<'_, S> {}

impl<'a, S> TupleSketchView<'a, S> {
    /// Returns the 16-bit seed hash.
    pub fn seed_hash(&self) -> u16 {
        match self.0 {
            TupleSketchViewState::Mutable { table, .. } => table.seed_hash(),
            TupleSketchViewState::Compact(sketch) => sketch.seed_hash(),
        }
    }

    /// Returns theta as a `u64` threshold.
    pub fn theta64(&self) -> u64 {
        match self.0 {
            TupleSketchViewState::Mutable { table, is_empty } => {
                if is_empty {
                    MAX_THETA
                } else {
                    table.retention_theta()
                }
            }
            TupleSketchViewState::Compact(sketch) => sketch.theta64(),
        }
    }

    /// Returns theta as a fraction in `[0.0, 1.0]`.
    pub fn theta(&self) -> f64 {
        common::theta_fraction(self.theta64())
    }

    /// Returns `true` if the viewed sketch is empty.
    pub fn is_empty(&self) -> bool {
        match self.0 {
            TupleSketchViewState::Mutable { is_empty, .. } => is_empty,
            TupleSketchViewState::Compact(sketch) => sketch.is_empty(),
        }
    }

    /// Returns `true` if the viewed sketch is in estimation mode.
    pub fn is_estimation_mode(&self) -> bool {
        !self.is_empty() && self.theta64() < MAX_THETA
    }

    /// Returns the cardinality estimate.
    pub fn estimate(&self) -> f64 {
        common::estimate(self.num_retained(), self.theta64())
    }

    /// Returns the approximate lower error bound for `num_std_dev`.
    pub fn lower_bound(&self, num_std_dev: NumStdDev) -> f64 {
        common::lower_bound(self.num_retained(), self.theta64(), num_std_dev)
    }

    /// Returns the approximate upper error bound for `num_std_dev`.
    pub fn upper_bound(&self, num_std_dev: NumStdDev) -> f64 {
        common::upper_bound(self.num_retained(), self.theta64(), num_std_dev)
    }

    /// Returns whether retained entries are ordered by ascending hash.
    pub fn is_ordered(&self) -> bool {
        match self.0 {
            TupleSketchViewState::Mutable { .. } => false,
            TupleSketchViewState::Compact(sketch) => sketch.is_ordered(),
        }
    }

    /// Returns an iterator over retained entries.
    pub fn iter(self) -> impl Iterator<Item = &'a TupleEntry<S>> + 'a {
        match self.0 {
            TupleSketchViewState::Mutable { table, .. } => {
                TupleSketchIter::Mutable(table.iter_entries())
            }
            TupleSketchViewState::Compact(sketch) => {
                TupleSketchIter::Compact(sketch.compact_state.retained_entries().iter())
            }
        }
    }

    /// Returns a compact sketch containing entries whose summaries satisfy `predicate`.
    ///
    /// The source sketch is unchanged. If `ordered` is `true`, the result is sorted by ascending
    /// hash. An already ordered input remains ordered even when `ordered` is `false`.
    ///
    /// For a subset estimate, use a predicate that depends on the summary independently of
    /// iteration order. Compaction can change the order in which summaries are visited.
    ///
    /// The result preserves the source's seed hash and theta. If no retained entries match, an
    /// exact sketch produces an empty result. A sampled sketch stays in estimation mode because
    /// unsampled keys may match.
    pub fn filter(
        self,
        mut predicate: impl FnMut(&S) -> bool,
        ordered: bool,
    ) -> CompactTupleSketch<S>
    where
        S: Clone,
    {
        let entries: Vec<_> = self
            .iter()
            .filter(|entry| predicate(entry.summary()))
            .cloned()
            .collect();
        let theta = self.theta64();
        let seed_hash = self.seed_hash();
        let compact_state = if entries.is_empty() && theta == MAX_THETA {
            CompactSketchState::empty(seed_hash)
        } else {
            CompactSketchState::compact(entries, theta, seed_hash, self.is_ordered(), ordered)
        };
        CompactTupleSketch::from_compact_state(compact_state)
    }

    /// Returns the number of retained entries.
    pub fn num_retained(&self) -> usize {
        match self.0 {
            TupleSketchViewState::Mutable { table, .. } => table.num_retained(),
            TupleSketchViewState::Compact(sketch) => sketch.num_retained(),
        }
    }
}

impl<S> SketchView for TupleSketchView<'_, S> {
    type Entry = TupleEntry<S>;

    fn metadata(self) -> ThetaFamilySketchMetadata {
        if self.is_empty() {
            ThetaFamilySketchMetadata::Empty
        } else {
            ThetaFamilySketchMetadata::NonEmpty {
                seed_hash: self.seed_hash(),
                theta: self.theta64(),
                ordered: self.is_ordered(),
                num_retained: self.num_retained(),
            }
        }
    }

    fn entries(self) -> impl Iterator<Item: Borrow<Self::Entry>> {
        self.iter()
    }

    #[inline]
    fn hash_table(&self) -> Option<&SketchHashTable<Self::Entry>> {
        match self.0 {
            TupleSketchViewState::Mutable { table, .. } => Some(table),
            TupleSketchViewState::Compact(_) => None,
        }
    }
}

impl<'a, S, Init, Update> From<&'a TupleSketch<S, Init, Update>> for TupleSketchView<'a, S> {
    fn from(sketch: &'a TupleSketch<S, Init, Update>) -> Self {
        Self(TupleSketchViewState::Mutable {
            table: &sketch.table,
            is_empty: sketch.is_empty,
        })
    }
}

impl<'a, S> From<&'a CompactTupleSketch<S>> for TupleSketchView<'a, S> {
    fn from(sketch: &'a CompactTupleSketch<S>) -> Self {
        Self(TupleSketchViewState::Compact(sketch))
    }
}

/// Mutable Tuple sketch for building from input data.
///
/// Each retained key has a summary of type `S`. [`TupleSketchBuilder::build`] creates additive
/// summaries. [`TupleSketchBuilder::build_with`] fixes the initializer and update function for the
/// lifetime of the sketch, including after [`reset`](Self::reset).
///
/// See the [module level documentation](super) for more.
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "tuple")]
/// # {
/// use datasketches::tuple::TupleSketchBuilder;
///
/// let mut sketch = TupleSketchBuilder::default().build::<u64>().unwrap();
/// sketch.update("apple", 1);
/// sketch.update("apple", 1);
/// assert!(sketch.estimate() >= 1.0);
/// assert_eq!(sketch.num_retained(), 1);
/// # }
/// ```
#[derive(Clone)]
pub struct TupleSketch<S, Init = (), Update = ()> {
    table: TupleHashTable<S>,
    // Public emptiness tracks update calls, not retained entries: theta may screen every update.
    is_empty: bool,
    create_summary: Init,
    apply_update: Update,
}

impl<S, Init, Update> fmt::Debug for TupleSketch<S, Init, Update> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TupleSketch")
            .field("lg_k", &self.lg_k())
            .field("seed_hash", &self.seed_hash())
            .field("is_empty", &self.is_empty())
            .field("is_estimation_mode", &self.is_estimation_mode())
            .field("num_retained", &self.num_retained())
            .field("theta64", &self.theta64())
            .field("estimate", &self.estimate())
            .finish()
    }
}

impl<S: Default> TupleSketch<S> {
    /// Adds `value` to the summary for `key`, starting at `S::default()` for a new key. Keys
    /// screened out by theta leave all summaries unchanged.
    pub fn update<Input>(&mut self, key: impl Hash, value: Input)
    where
        S: AddAssign<Input>,
    {
        self.table
            .update(key, S::default, |summary| *summary += value);
        self.is_empty = false;
    }
}

impl<Summary, Init, Update> TupleSketch<Summary, Init, Update>
where
    Init: Fn() -> Summary,
{
    /// Folds `value` into the summary for `key` using the functions supplied to
    /// [`TupleSketchBuilder::build_with`]. Keys screened out by theta invoke neither function.
    pub fn update<Input>(&mut self, key: impl Hash, value: Input)
    where
        Update: Fn(&mut Summary, Input),
    {
        self.table.update(key, &self.create_summary, |summary| {
            (self.apply_update)(summary, value)
        });
        self.is_empty = false;
    }
}

impl<S, Init, Update> TupleSketch<S, Init, Update> {
    /// Returns a read-only view accepted by Tuple set operations.
    pub fn as_view(&self) -> TupleSketchView<'_, S> {
        self.into()
    }

    /// Returns the cardinality (distinct key count) estimate.
    pub fn estimate(&self) -> f64 {
        common::estimate(self.num_retained(), self.theta64())
    }

    /// Returns theta as a fraction in `[0.0, 1.0]`.
    pub fn theta(&self) -> f64 {
        common::theta_fraction(self.theta64())
    }

    /// Returns theta as a `u64`.
    ///
    /// An empty sketch reports `MAX_THETA` even when it was built with a sampling probability
    /// below `1.0`.
    pub fn theta64(&self) -> u64 {
        if self.is_empty {
            MAX_THETA
        } else {
            self.table.retention_theta()
        }
    }

    /// Returns the 16-bit seed hash.
    pub fn seed_hash(&self) -> u16 {
        self.table.seed_hash()
    }

    /// Returns `true` if the sketch is empty.
    pub fn is_empty(&self) -> bool {
        self.is_empty
    }

    /// Returns `true` if the sketch is in estimation mode.
    pub fn is_estimation_mode(&self) -> bool {
        !self.is_empty && self.table.retention_theta() < MAX_THETA
    }

    /// Returns the number of retained entries.
    pub fn num_retained(&self) -> usize {
        self.table.num_retained()
    }

    /// Returns the configured `lg_k`.
    pub fn lg_k(&self) -> u8 {
        self.table.lg_nom_size()
    }

    /// Trims the sketch to the capacity configured by `lg_k`.
    pub fn trim(&mut self) {
        self.table.trim();
    }

    /// Resets the sketch to the empty state.
    pub fn reset(&mut self) {
        self.table.reset();
        self.is_empty = true;
    }

    /// Returns an iterator over retained entries.
    pub fn iter(&self) -> impl Iterator<Item = &TupleEntry<S>> + '_ {
        self.table.iter()
    }

    /// Returns the approximate lower error bound given the number of standard deviations.
    pub fn lower_bound(&self, num_std_dev: NumStdDev) -> f64 {
        common::lower_bound(self.num_retained(), self.theta64(), num_std_dev)
    }

    /// Returns the approximate upper error bound given the number of standard deviations.
    pub fn upper_bound(&self, num_std_dev: NumStdDev) -> f64 {
        common::upper_bound(self.num_retained(), self.theta64(), num_std_dev)
    }

    /// Returns an estimate of the sketch's memory usage in bytes.
    pub fn estimated_size(&self) -> usize {
        size_of::<Init>() + size_of::<Update>() + self.table.estimated_size()
    }

    /// Returns this sketch in compact, immutable form.
    ///
    /// If `ordered` is `true`, retained entries are sorted by hash in ascending order.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "tuple")]
    /// # {
    /// use datasketches::tuple::TupleSketchBuilder;
    ///
    /// let mut sketch = TupleSketchBuilder::default().build::<u64>().unwrap();
    /// sketch.update("apple", 1);
    /// let compact = sketch.compact(true);
    /// assert_eq!(compact.num_retained(), 1);
    /// # }
    /// ```
    #[must_use = "compact returns a new compact sketch without modifying this sketch"]
    pub fn compact(&self, ordered: bool) -> CompactTupleSketch<S>
    where
        S: Clone,
    {
        let compact_state = if self.is_empty() {
            debug_assert_eq!(self.num_retained(), 0);
            CompactSketchState::empty(self.seed_hash())
        } else {
            self.table.to_non_empty_compact_state(ordered)
        };
        CompactTupleSketch::from_compact_state(compact_state)
    }
}

/// Compact (immutable) Tuple sketch.
///
/// This is the serialization-friendly form: a compact array of retained hash-summary pairs plus
/// theta and a 16-bit seed hash. It can be ordered (sorted ascending by hash) or unordered.
///
/// Built-in deserializers check that retained hashes are in `(0, theta)` and strictly increasing
/// for ordered images. They assume hashes in unordered images are unique.
#[derive(Clone)]
pub struct CompactTupleSketch<S> {
    compact_state: CompactSketchState<TupleEntry<S>>,
}

impl<S> fmt::Debug for CompactTupleSketch<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompactTupleSketch")
            .field("seed_hash", &self.seed_hash())
            .field("is_empty", &self.is_empty())
            .field("is_ordered", &self.is_ordered())
            .field("is_estimation_mode", &self.is_estimation_mode())
            .field("num_retained", &self.num_retained())
            .field("theta64", &self.theta64())
            .field("estimate", &self.estimate())
            .finish()
    }
}

impl<S> CompactTupleSketch<S> {
    pub(super) fn from_compact_state(compact_state: CompactSketchState<TupleEntry<S>>) -> Self {
        Self { compact_state }
    }

    /// Returns a read-only view accepted by Tuple set operations.
    pub fn as_view(&self) -> TupleSketchView<'_, S> {
        self.into()
    }

    /// Returns the cardinality (distinct key count) estimate.
    pub fn estimate(&self) -> f64 {
        common::estimate(self.num_retained(), self.theta64())
    }

    /// Returns theta as a fraction (0.0 to 1.0).
    pub fn theta(&self) -> f64 {
        common::theta_fraction(self.theta64())
    }

    /// Returns theta as `u64`.
    pub fn theta64(&self) -> u64 {
        self.compact_state.theta()
    }

    /// Returns `true` if the sketch is empty.
    pub fn is_empty(&self) -> bool {
        self.compact_state.is_empty()
    }

    /// Returns `true` if the sketch is in estimation mode.
    pub fn is_estimation_mode(&self) -> bool {
        self.compact_state.is_estimation_mode()
    }

    /// Returns the number of retained entries.
    pub fn num_retained(&self) -> usize {
        self.retained_entries().len()
    }

    /// Returns `true` if retained entries are ordered (sorted ascending by hash).
    pub fn is_ordered(&self) -> bool {
        self.compact_state.is_ordered()
    }

    /// Returns the 16-bit fingerprint of the seed associated with this sketch.
    pub fn seed_hash(&self) -> u16 {
        self.compact_state.seed_hash()
    }

    /// Returns an iterator over retained entries.
    pub fn iter(&self) -> impl Iterator<Item = &TupleEntry<S>> + '_ {
        self.retained_entries().iter()
    }

    fn retained_entries(&self) -> &[TupleEntry<S>] {
        self.compact_state.retained_entries()
    }

    /// Returns the approximate lower error bound given the number of standard deviations.
    pub fn lower_bound(&self, num_std_dev: NumStdDev) -> f64 {
        common::lower_bound(self.num_retained(), self.theta64(), num_std_dev)
    }

    /// Returns the approximate upper error bound given the number of standard deviations.
    pub fn upper_bound(&self, num_std_dev: NumStdDev) -> f64 {
        common::upper_bound(self.num_retained(), self.theta64(), num_std_dev)
    }

    /// Returns an estimate of the sketch's memory usage in bytes.
    pub fn estimated_size(&self) -> usize {
        self.compact_state.retained_entries_capacity() * size_of::<TupleEntry<S>>()
    }

    /// Serializes this sketch into bytes in the compact Tuple binary format.
    ///
    /// The serialized data can be read by other DataSketches implementations when both sides use
    /// the same [`Value`] summary encoding.
    ///
    /// Empty sketches serialize with a zero seed hash.
    ///
    /// # Panics
    ///
    /// Panics if encoding a summary exceeds a length limit of its [`Value`] implementation (for
    /// example, a `String` longer than `u32::MAX` bytes).
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "tuple")]
    /// # {
    /// use datasketches::tuple::TupleSketchBuilder;
    ///
    /// let mut sketch = TupleSketchBuilder::default().build::<u64>().unwrap();
    /// sketch.update("apple", 1);
    /// let bytes = sketch.compact(true).serialize();
    /// assert!(!bytes.is_empty());
    /// # }
    /// ```
    pub fn serialize(&self) -> Vec<u8>
    where
        S: Value,
    {
        serialize_compact_uncompressed(&self.compact_state)
    }

    /// Deserializes a compact Tuple sketch using the default hash seed.
    ///
    /// The input slice must contain exactly one serialized image. Use [`Self::deserialize_frame`]
    /// to decode a single frame from a concatenated or padded buffer, or [`Self::deserialize_with`]
    /// and [`Self::deserialize_frame_with`] with [`SeededDeserializer`] to supply
    /// a custom hash seed.
    ///
    /// Also accepts data serialized by other DataSketches implementations when both sides use the
    /// same [`Value`] summary encoding.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`] if the image is truncated, malformed, violates the
    /// sketch's invariants, or contains trailing bytes. For non-empty images, the stored seed
    /// hash must match the default seed hash. Errors from [`Value::decode`] are propagated.
    pub fn deserialize(bytes: &[u8]) -> Result<Self, Error>
    where
        S: Value,
    {
        Self::deserialize_with(bytes, SeededDeserializer::new(DEFAULT_UPDATE_SEED))
    }

    /// Deserializes a complete sketch from `bytes` using the supplied [`Deserializer`].
    ///
    /// # Deserializers
    ///
    /// * [`SeededDeserializer`] decodes the complete slice with the supplied hash seed and rejects
    ///   trailing bytes.
    ///
    /// Empty sketches use the supplied seed hash regardless of the stored hash.
    ///
    /// # Errors
    ///
    /// Returns any error produced by `deserializer`. The built-in deserializer returns
    /// [`ErrorKind::InvalidData`] if the image is truncated, malformed, violates the sketch's
    /// invariants, or contains trailing bytes. The supplied seed's 16-bit hash must be nonzero
    /// and match any seed hash validated by the format. Errors from [`Value::decode`] are
    /// propagated.
    pub fn deserialize_with<D: Deserializer<Self>>(
        bytes: &[u8],
        deserializer: D,
    ) -> Result<Self, Error> {
        deserializer.deserialize(bytes)
    }

    /// Deserializes one self-delimiting sketch frame from the front of `bytes` using the default
    /// hash seed, returning the decoded sketch and the remaining unread bytes.
    ///
    /// Use [`Self::deserialize_frame_with`] with [`SeededDeserializer`] to supply
    /// a custom hash seed.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`] if the leading frame is truncated, malformed, or
    /// violates the sketch's invariants. For non-empty images, the stored seed hash must match
    /// the default seed hash. Errors from [`Value::decode`] are propagated.
    pub fn deserialize_frame(bytes: &[u8]) -> Result<(Self, &[u8]), Error>
    where
        S: Value,
    {
        Self::deserialize_frame_with(bytes, SeededDeserializer::new(DEFAULT_UPDATE_SEED))
    }

    /// Deserializes one self-delimiting sketch frame from the front of `bytes` using the supplied
    /// [`FrameDeserializer`], returning the decoded sketch and the remaining unread bytes.
    ///
    /// # Deserializers
    ///
    /// * [`SeededDeserializer`] decodes one leading frame with the supplied hash seed and returns
    ///   `(sketch, remaining)`.
    ///
    /// Empty sketches use the supplied seed hash regardless of the stored hash.
    ///
    /// # Errors
    ///
    /// Returns any error produced by `deserializer`. The built-in deserializer returns
    /// [`ErrorKind::InvalidData`] if the leading frame is truncated, malformed, or violates the
    /// sketch's invariants. The supplied seed's 16-bit hash must be nonzero and match any seed
    /// hash validated by the format. Errors from [`Value::decode`] are propagated.
    pub fn deserialize_frame_with<D: FrameDeserializer<Self>>(
        bytes: &[u8],
        deserializer: D,
    ) -> Result<(Self, &[u8]), Error> {
        deserializer.deserialize_frame(bytes)
    }

    fn deserialize_inner(cursor: &mut BytesReader<'_>, seed: u64) -> Result<Self, Error>
    where
        S: Value,
    {
        let expected_seed_hash = compute_seed_hash(seed, ErrorKind::InvalidData)?;
        // Read the full 8-byte preamble up front so the canonical-empty mask can examine it as a
        // single little-endian u64, matching DataSketches C++ `check_empty_v3` and Java
        // `EmptyCompactSketch`.
        let preamble = cursor
            .read_slice(8)
            .map_err(insufficient_data("preamble"))?;
        // `read_slice(8)` guarantees an 8-byte slice, so indexing is in bounds.
        let pre_longs = preamble[0];
        let ser_ver = preamble[1];
        let family_id = preamble[2];
        let sketch_type = preamble[3];
        // preamble[4] is the unused byte, validated by the canonical-empty mask for v3 images.
        let flags = preamble[5];
        let seed_hash = u16::from_le_bytes([preamble[6], preamble[7]]);

        Family::TUPLE.validate_id(family_id)?;
        ensure_preamble_longs_in(&[1, 2, 3], pre_longs)?;
        if ser_ver != SERIAL_VERSION && ser_ver != SERIAL_VERSION_LEGACY {
            return Err(Error::deserial(format!(
                "unsupported serial version: expected {} or {}, got {ser_ver}",
                SERIAL_VERSION, SERIAL_VERSION_LEGACY,
            )));
        }
        if sketch_type != SKETCH_TYPE && sketch_type != SKETCH_TYPE_LEGACY {
            return Err(Error::deserial(format!(
                "unsupported sketch type: expected {} or {}, got {sketch_type}",
                SKETCH_TYPE, SKETCH_TYPE_LEGACY,
            )));
        }

        let empty = (flags & FLAGS_IS_EMPTY) != 0;
        let ordered = (flags & FLAGS_IS_ORDERED) != 0;

        // The canonical empty compact Tuple image is the single-word preamble (pre_longs = 1).
        // For serial version 3 the entire preamble is checked against the canonical-empty mask
        // shared with DataSketches C++ (`check_empty_v3`) and Java (`checkEmptyPre0`): pre_longs,
        // serial version, family, sketch type, the unused byte 4, and the read-only/empty/compact
        // flags must match exactly; the reserved, single-item, and high two flag bits must be
        // clear; the ordered flag and the seed hash are ignored. Legacy serial-version-1 empty
        // images are not masked upstream and only need a single-word preamble here.
        if empty && pre_longs != 1 {
            return Err(Error::deserial(format!(
                "empty Tuple sketch must use the canonical single-word preamble (pre_longs = 1), got pre_longs = {pre_longs}"
            )));
        }
        if empty && ser_ver == SERIAL_VERSION {
            let pre0 = u64::from_le_bytes(preamble.try_into().expect("preamble is 8 bytes"));
            if (pre0 & EMPTY_SKETCH_MASK) != EMPTY_SKETCH_TEST {
                return Err(Error::deserial(format!(
                    "empty Tuple sketch preamble does not match the canonical-empty mask: 0x{pre0:016x}"
                )));
            }
        }

        if !empty {
            check_seed_hash(
                expected_seed_hash,
                seed_hash,
                "deserialized CompactTupleSketch",
                ErrorKind::InvalidData,
            )?;
        }

        let (num_entries, theta) = if pre_longs == 1 {
            (1, MAX_THETA)
        } else {
            let (count, theta) = read_count_and_theta(cursor, pre_longs)?;
            if empty && count != 0 {
                return Err(Error::deserial(
                    "empty Tuple sketch has nonzero num_entries",
                ));
            }
            (count, theta)
        };

        if empty {
            return Ok(Self::from_compact_state(CompactSketchState::empty(
                expected_seed_hash,
            )));
        }

        // Specialize once per image so unordered entries need no running lower bound.
        if ordered {
            Self::read_entries::<true>(cursor, num_entries, theta, seed_hash)
        } else {
            Self::read_entries::<false>(cursor, num_entries, theta, seed_hash)
        }
        .map(Self::from_compact_state)
    }

    fn read_entries<const ORDERED: bool>(
        cursor: &mut BytesReader<'_>,
        num_entries: usize,
        theta: u64,
        seed_hash: u16,
    ) -> Result<CompactSketchState<TupleEntry<S>>, Error>
    where
        S: Value,
    {
        // Every entry includes a hash, even if the summary encodes to zero bytes.
        if num_entries > cursor.len() / size_of::<u64>() {
            return Err(Error::deserial("insufficient data for Tuple entry hashes"));
        }
        let mut retained_entries =
            Vec::with_capacity(cursor.initial_capacity::<TupleEntry<S>>(num_entries));
        let mut lower_bound = 0;
        for _ in 0..num_entries {
            let hash = cursor
                .read_u64_le()
                .map_err(insufficient_data("entry_hash"))?;
            check_retained_hash(hash, lower_bound, theta)?;
            if ORDERED {
                lower_bound = hash;
            }
            let summary = S::decode(cursor)?;
            retained_entries.push(TupleEntry::new(hash, summary));
        }

        Ok(CompactSketchState::non_empty(
            retained_entries,
            theta,
            seed_hash,
            ORDERED,
        ))
    }
}

impl<S: Value> Deserializer<CompactTupleSketch<S>> for SeededDeserializer {
    fn deserialize(self, bytes: &[u8]) -> Result<CompactTupleSketch<S>, Error> {
        BytesReader::decode_complete(bytes, "Tuple", |cursor| {
            CompactTupleSketch::deserialize_inner(cursor, self.seed())
        })
    }
}

impl<S: Value> FrameDeserializer<CompactTupleSketch<S>> for SeededDeserializer {
    fn deserialize_frame(self, bytes: &[u8]) -> Result<(CompactTupleSketch<S>, &[u8]), Error> {
        BytesReader::decode_frame(bytes, |cursor| {
            CompactTupleSketch::deserialize_inner(cursor, self.seed())
        })
    }
}

/// Builder for [`TupleSketch`].
///
/// Configuration is checked when [`build`](Self::build) or [`build_with`](Self::build_with) is
/// called.
#[derive(Debug, Clone)]
pub struct TupleSketchBuilder {
    lg_k: u8,
    resize_factor: ResizeFactor,
    sampling_probability: f32,
    seed: u64,
}

impl Default for TupleSketchBuilder {
    fn default() -> Self {
        Self {
            lg_k: DEFAULT_LG_K,
            resize_factor: ResizeFactor::X8,
            sampling_probability: 1.0,
            seed: DEFAULT_UPDATE_SEED,
        }
    }
}

impl TupleSketchBuilder {
    /// Sets `lg_k`, the base-2 logarithm of the nominal capacity.
    pub fn lg_k(mut self, lg_k: u8) -> Self {
        self.lg_k = lg_k;
        self
    }

    /// Sets the resize factor.
    pub fn resize_factor(mut self, factor: ResizeFactor) -> Self {
        self.resize_factor = factor;
        self
    }

    /// Sets the initial uniform sampling probability in `[2^-63, 1.0]`.
    pub fn sampling_probability(mut self, probability: f32) -> Self {
        self.sampling_probability = probability;
        self
    }

    /// Sets the hash seed.
    pub fn seed(mut self, seed: u64) -> Self {
        self.seed = seed;
        self
    }

    /// Builds an additive sketch. Each new summary starts at `S::default()` and accepts any update
    /// type `Input` for which `S` implements [`AddAssign<Input>`].
    ///
    /// # Errors
    ///
    /// Returns an error if `lg_k` is outside `[4, 26]`, `sampling_probability` is outside
    /// `[2^-63, 1.0]`, or the computed seed hash is zero.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "tuple")]
    /// # {
    /// use datasketches::tuple::TupleSketchBuilder;
    ///
    /// let mut sketch = TupleSketchBuilder::default().build::<String>().unwrap();
    /// sketch.update("key", "hello");
    /// sketch.update("key", " world");
    /// assert_eq!(sketch.iter().next().unwrap().summary(), "hello world");
    /// # }
    /// ```
    pub fn build<S: Default>(self) -> Result<TupleSketch<S>, Error> {
        self.build_inner((), ())
    }

    /// Builds a sketch that calls `create_summary()` for each new key that passes theta screening.
    /// `apply_update(summary, value)` runs for every accepted value, including the first.
    ///
    /// Arrays and vectors can share a slice input type. If each update borrows a different
    /// temporary, pass a function item or define a closure with explicit argument types before
    /// calling `build_with`. For an inline closure, Rust may infer one lifetime for all updates.
    ///
    /// # Errors
    ///
    /// Returns an error if `lg_k` is outside `[4, 26]`, `sampling_probability` is outside
    /// `[2^-63, 1.0]`, or the computed seed hash is zero.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[cfg(feature = "tuple")]
    /// # {
    /// use datasketches::tuple::TupleSketchBuilder;
    ///
    /// let mut sketch = TupleSketchBuilder::default()
    ///     .build_with(|| 0_u64, |max, value| *max = (*max).max(value))
    ///     .unwrap();
    /// sketch.update("key", 7);
    /// sketch.update("key", 3);
    /// assert_eq!(sketch.iter().next().unwrap().summary(), &7);
    /// # }
    /// ```
    ///
    /// ```
    /// # #[cfg(feature = "tuple")]
    /// # {
    /// use datasketches::tuple::TupleSketchBuilder;
    ///
    /// let mut sketch = TupleSketchBuilder::default()
    ///     .build_with(Vec::new, Vec::<u64>::extend_from_slice)
    ///     .unwrap();
    /// for batch in [vec![1, 2], vec![3]] {
    ///     sketch.update("key", batch.as_slice());
    /// }
    /// assert_eq!(sketch.iter().next().unwrap().summary(), &[1, 2, 3]);
    /// # }
    /// ```
    pub fn build_with<Summary, Input, Init, Update>(
        self,
        create_summary: Init,
        apply_update: Update,
    ) -> Result<TupleSketch<Summary, Init, Update>, Error>
    where
        Init: Fn() -> Summary,
        Update: Fn(&mut Summary, Input),
    {
        self.build_inner(create_summary, apply_update)
    }

    fn build_inner<S, Init, Update>(
        self,
        create_summary: Init,
        apply_update: Update,
    ) -> Result<TupleSketch<S, Init, Update>, Error> {
        Ok(TupleSketch {
            table: TupleHashTable::new(
                self.lg_k,
                self.resize_factor,
                self.sampling_probability,
                self.seed,
            )?,
            is_empty: true,
            create_summary,
            apply_update,
        })
    }
}
