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

//! Theta sketch implementation
//!
//! This module provides ThetaSketch (mutable) and CompactThetaSketch (immutable)
//! for cardinality estimation.

use std::collections::HashSet;
use std::fmt;
use std::hash::Hash;
use std::iter::FusedIterator;
use std::slice;

use crate::codec::BytesReader;
use crate::codec::Deserializer;
use crate::codec::FrameDeserializer;
use crate::codec::SeededDeserializer;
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
use crate::theta::hash_table::ThetaEntry;
use crate::theta::hash_table::ThetaHashTable;
use crate::theta::serialization;
use crate::theta::serialization::V2_PREAMBLE_EMPTY;
use crate::theta::serialization::V2_PREAMBLE_ESTIMATE;
use crate::theta::serialization::V2_PREAMBLE_PRECISE;
use crate::thetafamily::common::binomial_bounds;
use crate::thetafamily::common::constants::DEFAULT_LG_K;
use crate::thetafamily::common::constants::FLAGS_IS_EMPTY;
use crate::thetafamily::common::constants::FLAGS_IS_ORDERED;
use crate::thetafamily::common::constants::MAX_THETA;
use crate::thetafamily::common::fold_hash::FoldHashState;
use crate::thetafamily::entry::EntrySketch;
use crate::thetafamily::entry::KeySketch;
use crate::thetafamily::entry::SketchEntry;
use crate::thetafamily::entry::hash_table::SketchHashTable;
use crate::thetafamily::entry::hash_table::SketchHashTableIter;
use crate::thetafamily::entry::sketch_state::CompactSketchState;
use crate::thetafamily::entry::sketch_state::ThetaFamilySketchMetadata;

/// Read-only view for Theta sketches.
///
/// The view borrows either a mutable [`ThetaSketch`] or immutable [`CompactThetaSketch`] and is
/// accepted by Theta set operations. Create one with [`ThetaSketch::as_view`],
/// [`CompactThetaSketch::as_view`], or the corresponding `From` conversion.
///
/// # Examples
///
/// ```
/// use datasketches::theta::ThetaSketchBuilder;
///
/// let mut sketch = ThetaSketchBuilder::default().build().unwrap();
/// sketch.update("apple");
/// let view = sketch.as_view();
/// assert_eq!(view.num_retained(), 1);
/// ```
#[derive(Clone, Copy)]
pub struct ThetaSketchView<'a>(ThetaSketchViewState<'a>);

#[derive(Clone, Copy)]
enum ThetaSketchViewState<'a> {
    Mutable(&'a ThetaSketch),
    Compact(&'a CompactThetaSketch),
}

impl fmt::Debug for ThetaSketchView<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ThetaSketchView")
            .field("seed_hash", &self.seed_hash())
            .field("is_empty", &self.is_empty())
            .field("is_ordered", &self.is_ordered())
            .field("num_retained", &self.num_retained())
            .field("theta64", &self.theta64())
            .finish()
    }
}

enum ThetaSketchIter<'a> {
    Mutable(SketchHashTableIter<'a, ThetaEntry>),
    Compact(slice::Iter<'a, u64>),
}

impl Iterator for ThetaSketchIter<'_> {
    type Item = ThetaEntry;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Mutable(iter) => iter.next().copied(),
            Self::Compact(iter) => iter.next().map(|&hash| ThetaEntry::new(hash)),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Mutable(iter) => iter.size_hint(),
            Self::Compact(iter) => iter.size_hint(),
        }
    }
}

impl ExactSizeIterator for ThetaSketchIter<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Mutable(iter) => iter.len(),
            Self::Compact(iter) => iter.len(),
        }
    }
}

impl FusedIterator for ThetaSketchIter<'_> {}

impl<'a> ThetaSketchView<'a> {
    /// Returns the 16-bit seed hash.
    pub fn seed_hash(&self) -> u16 {
        match self.0 {
            ThetaSketchViewState::Mutable(sketch) => sketch.seed_hash(),
            ThetaSketchViewState::Compact(sketch) => sketch.seed_hash(),
        }
    }

    /// Returns theta as a `u64` threshold.
    pub fn theta64(&self) -> u64 {
        match self.0 {
            ThetaSketchViewState::Mutable(sketch) => sketch.theta64(),
            ThetaSketchViewState::Compact(sketch) => sketch.theta64(),
        }
    }

    /// Returns `true` if the viewed sketch is empty.
    pub fn is_empty(&self) -> bool {
        match self.0 {
            ThetaSketchViewState::Mutable(sketch) => sketch.is_empty(),
            ThetaSketchViewState::Compact(sketch) => sketch.is_empty(),
        }
    }

    /// Returns whether retained entries are ordered by ascending hash.
    pub fn is_ordered(&self) -> bool {
        match self.0 {
            ThetaSketchViewState::Mutable(_) => false,
            ThetaSketchViewState::Compact(sketch) => sketch.is_ordered(),
        }
    }

    /// Returns an iterator over retained entries.
    pub fn iter(self) -> impl Iterator<Item = ThetaEntry> + 'a {
        match self.0 {
            ThetaSketchViewState::Mutable(sketch) => {
                ThetaSketchIter::Mutable(sketch.table.iter_entries())
            }
            ThetaSketchViewState::Compact(sketch) => {
                ThetaSketchIter::Compact(sketch.compact_state.retained_entries().iter())
            }
        }
    }

    /// Returns the number of retained entries.
    pub fn num_retained(&self) -> usize {
        match self.0 {
            ThetaSketchViewState::Mutable(sketch) => sketch.num_retained(),
            ThetaSketchViewState::Compact(sketch) => sketch.num_retained(),
        }
    }
}

impl KeySketch for ThetaSketchView<'_> {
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

    fn hashes(self) -> impl Iterator<Item = u64> {
        self.iter().map(|entry| entry.hash())
    }

    #[inline]
    fn hash_table(&self) -> Option<&SketchHashTable<impl SketchEntry>> {
        match self.0 {
            ThetaSketchViewState::Mutable(sketch) => Some(&sketch.table),
            ThetaSketchViewState::Compact(_) => None,
        }
    }
}

impl EntrySketch for ThetaSketchView<'_> {
    type Entry = ThetaEntry;

    fn entries(self) -> impl Iterator<Item = Self::Entry> {
        self.iter()
    }
}

impl<'a> From<&'a ThetaSketch> for ThetaSketchView<'a> {
    fn from(sketch: &'a ThetaSketch) -> Self {
        Self(ThetaSketchViewState::Mutable(sketch))
    }
}

impl<'a> From<&'a CompactThetaSketch> for ThetaSketchView<'a> {
    fn from(sketch: &'a CompactThetaSketch) -> Self {
        Self(ThetaSketchViewState::Compact(sketch))
    }
}

/// Mutable theta sketch for building from input data.
///
/// See the [module level documentation](super) for more.
#[derive(Clone)]
pub struct ThetaSketch {
    table: ThetaHashTable,
    // Public emptiness tracks update calls, not retained entries: theta may screen every update.
    is_empty: bool,
}

impl fmt::Debug for ThetaSketch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ThetaSketch")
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

impl ThetaSketch {
    /// Returns a read-only view accepted by Theta set operations.
    pub fn as_view(&self) -> ThetaSketchView<'_> {
        self.into()
    }

    /// Updates the sketch with a hashable value.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::hash::value::raw_bytes;
    /// use datasketches::theta::ThetaSketchBuilder;
    ///
    /// let mut sketch = ThetaSketchBuilder::default().build().unwrap();
    /// sketch.update("apple");
    /// assert!(sketch.estimate() >= 1.0);
    ///
    /// let mut sketch = ThetaSketchBuilder::default().build().unwrap();
    /// sketch.update(raw_bytes::from_str("apple"));
    /// assert!(sketch.estimate() >= 1.0);
    /// ```
    pub fn update<T: Hash>(&mut self, value: T) {
        self.is_empty = false;
        self.table.try_insert(value);
    }

    /// Returns the cardinality estimate.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::theta::ThetaSketchBuilder;
    ///
    /// let mut sketch = ThetaSketchBuilder::default().build().unwrap();
    /// sketch.update("apple");
    /// assert!(sketch.estimate() >= 1.0);
    /// ```
    pub fn estimate(&self) -> f64 {
        if self.is_empty() {
            return 0.0;
        }
        let num_retained = self.table.num_retained() as f64;
        let theta = self.theta64() as f64 / MAX_THETA as f64;
        num_retained / theta
    }

    /// Returns theta as a fraction in `[0.0, 1.0]`.
    pub fn theta(&self) -> f64 {
        self.theta64() as f64 / MAX_THETA as f64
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

    /// Resets the sketch to its empty state.
    pub fn reset(&mut self) {
        self.table.reset();
        self.is_empty = true;
    }

    /// Returns an iterator over retained entries.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::theta::ThetaSketchBuilder;
    ///
    /// let mut sketch = ThetaSketchBuilder::default().build().unwrap();
    /// sketch.update("apple");
    /// let mut iter = sketch.iter();
    /// assert!(iter.next().is_some());
    /// ```
    pub fn iter(&self) -> impl Iterator<Item = ThetaEntry> + '_ {
        self.table.iter_entries().copied()
    }

    /// Returns this sketch in compact, immutable form.
    ///
    /// If `ordered` is `true`, retained hash values are sorted in ascending order.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::theta::ThetaSketchBuilder;
    ///
    /// let mut sketch = ThetaSketchBuilder::default().build().unwrap();
    /// sketch.update("apple");
    /// let compact = sketch.compact(true);
    /// assert_eq!(compact.num_retained(), 1);
    /// ```
    #[must_use = "compact returns a new compact sketch without modifying this sketch"]
    pub fn compact(&self, ordered: bool) -> CompactThetaSketch {
        let compact_state = if self.is_empty() {
            debug_assert_eq!(self.num_retained(), 0);
            CompactSketchState::empty(self.seed_hash())
        } else {
            self.table.to_non_empty_compact_hashes(ordered)
        };
        CompactThetaSketch::from_compact_state(compact_state)
    }

    /// Returns the approximate lower error bound for the specified number of standard deviations.
    ///
    /// # Arguments
    ///
    /// * `num_std_dev`: The number of standard deviations for confidence bounds.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::common::NumStdDev;
    /// use datasketches::theta::ThetaSketchBuilder;
    ///
    /// let mut sketch = ThetaSketchBuilder::default().lg_k(12).build().unwrap();
    /// for i in 0..10000 {
    ///     sketch.update(i);
    /// }
    ///
    /// let estimate = sketch.estimate();
    /// let lower_bound = sketch.lower_bound(NumStdDev::Two);
    /// let upper_bound = sketch.upper_bound(NumStdDev::Two);
    ///
    /// assert!(lower_bound <= estimate);
    /// assert!(estimate <= upper_bound);
    /// ```
    pub fn lower_bound(&self, num_std_dev: NumStdDev) -> f64 {
        if !self.is_estimation_mode() {
            return self.num_retained() as f64;
        }
        // This is safe because sampling_probability is guaranteed to be > 0,
        // so theta will always be > 0, and binomial_bounds will never fail
        binomial_bounds::lower_bound(self.num_retained() as u64, self.theta(), num_std_dev)
            .expect("theta should always be valid")
    }

    /// Returns the approximate upper error bound for the specified number of standard deviations.
    ///
    /// # Arguments
    ///
    /// * `num_std_dev`: The number of standard deviations for confidence bounds.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::common::NumStdDev;
    /// use datasketches::theta::ThetaSketchBuilder;
    ///
    /// let mut sketch = ThetaSketchBuilder::default().lg_k(12).build().unwrap();
    /// for i in 0..10000 {
    ///     sketch.update(i);
    /// }
    ///
    /// let estimate = sketch.estimate();
    /// let lower_bound = sketch.lower_bound(NumStdDev::Two);
    /// let upper_bound = sketch.upper_bound(NumStdDev::Two);
    ///
    /// assert!(lower_bound <= estimate);
    /// assert!(estimate <= upper_bound);
    /// ```
    pub fn upper_bound(&self, num_std_dev: NumStdDev) -> f64 {
        if !self.is_estimation_mode() {
            return self.num_retained() as f64;
        }
        // This is safe because sampling_probability is guaranteed to be > 0,
        // so theta will always be > 0, and binomial_bounds will never fail
        binomial_bounds::upper_bound(
            self.num_retained() as u64,
            self.theta(),
            num_std_dev,
            self.is_empty(),
        )
        .expect("theta should always be valid")
    }

    /// Returns an estimate of the sketch's memory usage in bytes.
    pub fn estimated_size(&self) -> usize {
        self.table.estimated_size()
    }
}

/// Compact (immutable) theta sketch.
///
/// This is the serialized-friendly form of a theta sketch: a compact array of retained hash values
/// plus theta and a 16-bit seed hash. It can be ordered (sorted ascending) or unordered.
#[derive(Clone)]
pub struct CompactThetaSketch {
    compact_state: CompactSketchState<u64>,
}

impl fmt::Debug for CompactThetaSketch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompactThetaSketch")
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

impl CompactThetaSketch {
    pub(super) fn from_compact_state(compact_state: CompactSketchState<u64>) -> Self {
        Self { compact_state }
    }

    /// Returns a read-only view accepted by Theta set operations.
    pub fn as_view(&self) -> ThetaSketchView<'_> {
        self.into()
    }

    /// Returns the cardinality estimate.
    pub fn estimate(&self) -> f64 {
        if self.is_empty() {
            return 0.0;
        }
        let num_retained = self.num_retained() as f64;
        if self.theta64() == MAX_THETA {
            return num_retained;
        }
        let theta = self.theta();
        num_retained / theta
    }

    /// Returns theta as a fraction in `[0.0, 1.0]`.
    pub fn theta(&self) -> f64 {
        self.theta64() as f64 / MAX_THETA as f64
    }

    /// Returns theta as a `u64`.
    pub fn theta64(&self) -> u64 {
        self.compact_state.theta()
    }

    /// Returns `true` if this sketch is empty.
    pub fn is_empty(&self) -> bool {
        self.compact_state.is_empty()
    }

    /// Returns `true` if this sketch is in estimation mode.
    pub fn is_estimation_mode(&self) -> bool {
        self.compact_state.is_estimation_mode()
    }

    /// Returns the number of retained entries.
    pub fn num_retained(&self) -> usize {
        self.retained_hashes().len()
    }

    /// Returns `true` if retained entries are ordered (sorted ascending).
    pub fn is_ordered(&self) -> bool {
        self.compact_state.is_ordered()
    }

    /// Returns the 16-bit fingerprint of the seed associated with this sketch.
    pub fn seed_hash(&self) -> u16 {
        self.compact_state.seed_hash()
    }

    /// Returns an iterator over retained entries.
    pub fn iter(&self) -> impl Iterator<Item = ThetaEntry> + '_ {
        self.retained_hashes().iter().copied().map(ThetaEntry::new)
    }

    fn retained_hashes(&self) -> &[u64] {
        self.compact_state.retained_entries()
    }

    /// Returns the approximate lower error bound for the specified number of standard deviations.
    pub fn lower_bound(&self, num_std_dev: NumStdDev) -> f64 {
        if !self.is_estimation_mode() {
            return self.num_retained() as f64;
        }
        binomial_bounds::lower_bound(self.num_retained() as u64, self.theta(), num_std_dev)
            .expect("compact theta should always be valid")
    }

    /// Returns the approximate upper error bound for the specified number of standard deviations.
    pub fn upper_bound(&self, num_std_dev: NumStdDev) -> f64 {
        if !self.is_estimation_mode() {
            return self.num_retained() as f64;
        }
        binomial_bounds::upper_bound(
            self.num_retained() as u64,
            self.theta(),
            num_std_dev,
            self.is_empty(),
        )
        .expect("compact theta should always be valid")
    }

    /// Serializes this sketch into bytes in compressed form when possible.
    ///
    /// Falls back to [`Self::serialize`] when compression is not applicable.
    ///
    /// The serialized data can be read by other DataSketches implementations.
    pub fn serialize_compressed(&self) -> Vec<u8> {
        serialization::serialize_compact_compressed(&self.compact_state)
    }

    /// Serializes this sketch into bytes in the uncompressed compact Theta format.
    ///
    /// The serialized data can be read by other DataSketches implementations.
    ///
    /// Empty sketches serialize with a zero seed hash.
    pub fn serialize(&self) -> Vec<u8> {
        serialization::serialize_compact_uncompressed(&self.compact_state)
    }

    /// Deserializes a compact Theta sketch using the default hash seed.
    ///
    /// The input slice must contain exactly one serialized image. Use [`Self::deserialize_frame`]
    /// to decode a single frame from a concatenated or padded buffer, or [`Self::deserialize_with`]
    /// and [`Self::deserialize_frame_with`] with [`SeededDeserializer`] to supply a custom hash
    /// seed.
    ///
    /// Also accepts data serialized by other DataSketches implementations.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the image is
    /// truncated, malformed, violates the sketch's invariants, or contains trailing bytes. Any seed
    /// hash validated by the format must match the default seed hash.
    pub fn deserialize(bytes: &[u8]) -> Result<Self, Error> {
        Self::deserialize_with(bytes, SeededDeserializer::new(DEFAULT_UPDATE_SEED))
    }

    /// Deserializes a complete sketch from `bytes` using the supplied [`Deserializer`].
    ///
    /// # Deserializers
    ///
    /// * [`SeededDeserializer`] decodes the complete slice with the supplied hash seed and rejects
    ///   trailing bytes.
    ///
    /// Empty sketches use the supplied seed hash, except legacy 3-long v3 empty images,
    /// which validate the stored hash. A v3 single-item sketch also validates its stored hash.
    ///
    /// # Errors
    ///
    /// Returns any error produced by `deserializer`. The built-in deserializer returns
    /// [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the image is truncated,
    /// malformed, violates the sketch's invariants, or contains trailing bytes. The supplied seed's
    /// 16-bit hash must be nonzero and match any seed hash validated by the format.
    pub fn deserialize_with<D: Deserializer<Self>>(
        bytes: &[u8],
        deserializer: D,
    ) -> Result<Self, Error> {
        deserializer.deserialize(bytes)
    }

    /// Deserializes one self-delimiting sketch frame from the front of `bytes` using the default
    /// hash seed, returning the decoded sketch and the remaining unread bytes.
    ///
    /// Use [`Self::deserialize_frame_with`] with [`SeededDeserializer`] to supply a custom hash
    /// seed.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the leading
    /// frame is truncated, malformed, or violates the sketch's invariants. Any seed hash validated
    /// by the format must match the default seed hash.
    pub fn deserialize_frame(bytes: &[u8]) -> Result<(Self, &[u8]), Error> {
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
    /// Empty sketches use the supplied seed hash, except legacy 3-long v3 empty images,
    /// which validate the stored hash. A v3 single-item sketch also validates its stored hash.
    ///
    /// # Errors
    ///
    /// Returns any error produced by `deserializer`. The built-in deserializer returns
    /// [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the leading frame is
    /// truncated, malformed, or violates the sketch's invariants. The supplied seed's 16-bit hash
    /// must be nonzero and match any seed hash validated by the format.
    pub fn deserialize_frame_with<D: FrameDeserializer<Self>>(
        bytes: &[u8],
        deserializer: D,
    ) -> Result<(Self, &[u8]), Error> {
        deserializer.deserialize_frame(bytes)
    }

    fn deserialize_inner(cursor: &mut BytesReader<'_>, seed: u64) -> Result<Self, Error> {
        let expected_seed_hash = compute_seed_hash(seed, ErrorKind::InvalidData)?;
        let pre_longs = cursor
            .read_u8()
            .map_err(insufficient_data("preamble_longs"))?;
        let ser_ver = cursor
            .read_u8()
            .map_err(insufficient_data("serial_version"))?;
        let family_id = cursor.read_u8().map_err(insufficient_data("family_id"))?;

        Family::THETA.validate_id(family_id)?;

        // Validate pre_longs is within valid range for Theta sketch
        ensure_preamble_longs_in(&[1, 2, 3], pre_longs)?;

        match ser_ver {
            1 => Self::deserialize_v1(cursor, expected_seed_hash),
            2 => Self::deserialize_v2(pre_longs, cursor, expected_seed_hash),
            3 => Self::deserialize_v3(pre_longs, cursor, expected_seed_hash),
            4 => Self::deserialize_v4(pre_longs, cursor, expected_seed_hash),
            _ => Err(Error::deserial(format!(
                "unsupported serial version: expected 1, 2, 3, or 4, got {ser_ver}",
            ))),
        }
    }

    fn read_entries(
        cursor: &mut BytesReader<'_>,
        num_entries: usize,
        theta: u64,
        ordered: bool,
    ) -> Result<Vec<u64>, Error> {
        let required_bytes = num_entries
            .checked_mul(size_of::<u64>())
            .ok_or_else(|| Error::deserial("Theta entry payload length overflows"))?;
        let payload = cursor
            .read_slice(required_bytes)
            .map_err(insufficient_data("Theta entries"))?;
        let mut entries = Vec::with_capacity(num_entries);
        let mut prev_hash: Option<u64> = None;
        let mut seen = (!ordered && num_entries > 1).then(|| {
            HashSet::<u64, FoldHashState>::with_capacity_and_hasher(
                num_entries,
                FoldHashState::new(),
            )
        });
        for chunk in payload.chunks_exact(size_of::<u64>()) {
            let hash = u64::from_le_bytes(chunk.try_into().unwrap());
            if hash == 0 || hash >= theta {
                return Err(Error::deserial("corrupted: invalid retained hash value"));
            }
            if ordered {
                if prev_hash.is_some_and(|prev| hash <= prev) {
                    return Err(Error::deserial(
                        "corrupted: ordered hashes are not strictly increasing",
                    ));
                }
                prev_hash = Some(hash);
            } else if seen.as_mut().is_some_and(|seen| !seen.insert(hash)) {
                return Err(Error::deserial("corrupted: duplicate retained hash"));
            }
            entries.push(hash);
        }
        Ok(entries)
    }

    fn deserialize_theta(value: u64) -> Result<u64, Error> {
        if !(1..=MAX_THETA).contains(&value) {
            return Err(Error::deserial(format!(
                "corrupted: theta must be in [1, {MAX_THETA}], got {value}"
            )));
        }
        Ok(value)
    }

    fn deserialize_v1(
        cursor: &mut BytesReader<'_>,
        expected_seed_hash: u16,
    ) -> Result<Self, Error> {
        let seed_hash = expected_seed_hash;
        cursor.read_u8().map_err(insufficient_data("<unused>"))?;
        cursor
            .read_u32_le()
            .map_err(insufficient_data("<unused_u32_0>"))?;
        let num_entries = cursor
            .read_u32_le()
            .map_err(insufficient_data("num_entries"))? as usize;
        cursor
            .read_u32_le()
            .map_err(insufficient_data("<unused_u32_1>"))?;
        let theta = Self::deserialize_theta(
            cursor
                .read_u64_le()
                .map_err(insufficient_data("theta_long"))?,
        )?;

        if num_entries == 0 && theta == MAX_THETA {
            return Ok(Self::from_compact_state(CompactSketchState::empty(
                seed_hash,
            )));
        }

        let entries = Self::read_entries(cursor, num_entries, theta, true)?;

        Ok(Self::from_compact_state(CompactSketchState::non_empty(
            entries, theta, seed_hash, true,
        )))
    }

    fn deserialize_v2(
        pre_longs: u8,
        cursor: &mut BytesReader<'_>,
        expected_seed_hash: u16,
    ) -> Result<Self, Error> {
        cursor.read_u8().map_err(insufficient_data("<unused>"))?;
        cursor
            .read_u16_le()
            .map_err(insufficient_data("<unused_u16>"))?;
        let seed_hash = cursor
            .read_u16_le()
            .map_err(insufficient_data("seed_hash"))?;
        let (num_entries, theta) = match pre_longs {
            V2_PREAMBLE_EMPTY => (0, MAX_THETA),
            V2_PREAMBLE_PRECISE | V2_PREAMBLE_ESTIMATE => {
                let num_entries = cursor
                    .read_u32_le()
                    .map_err(insufficient_data("num_entries"))?
                    as usize;
                cursor
                    .read_u32_le()
                    .map_err(insufficient_data("<unused_u32>"))?;
                let theta = if pre_longs == V2_PREAMBLE_ESTIMATE {
                    Self::deserialize_theta(
                        cursor
                            .read_u64_le()
                            .map_err(insufficient_data("theta_long"))?,
                    )?
                } else {
                    MAX_THETA
                };
                (num_entries, theta)
            }
            _ => return Err(Error::invalid_preamble_longs(&[1, 2, 3], pre_longs)),
        };

        if num_entries == 0 && theta == MAX_THETA {
            return Ok(Self::from_compact_state(CompactSketchState::empty(
                expected_seed_hash,
            )));
        }

        check_seed_hash(
            expected_seed_hash,
            seed_hash,
            "deserialized CompactThetaSketch v2",
            ErrorKind::InvalidData,
        )?;
        let entries = Self::read_entries(cursor, num_entries, theta, true)?;
        Ok(Self::from_compact_state(CompactSketchState::non_empty(
            entries, theta, seed_hash, true,
        )))
    }

    fn deserialize_v3(
        pre_longs: u8,
        cursor: &mut BytesReader<'_>,
        expected_seed_hash: u16,
    ) -> Result<Self, Error> {
        cursor
            .read_u16_le()
            .map_err(insufficient_data("<unused_u32>"))?;
        let flags = cursor.read_u8().map_err(insufficient_data("flags"))?;
        let seed_hash = cursor
            .read_u16_le()
            .map_err(insufficient_data("seed_hash"))?;

        let empty = (flags & FLAGS_IS_EMPTY) != 0;
        if empty {
            if pre_longs != 1 && pre_longs != 3 {
                return Err(Error::invalid_preamble_longs(&[1, 3], pre_longs));
            }
            if pre_longs == 3 {
                check_seed_hash(
                    expected_seed_hash,
                    seed_hash,
                    "deserialized CompactThetaSketch v3",
                    ErrorKind::InvalidData,
                )?;
                let num_entries = cursor
                    .read_u32_le()
                    .map_err(insufficient_data("num_entries"))?;
                if num_entries != 0 {
                    return Err(Error::deserial(
                        "empty Theta sketch has nonzero num_entries",
                    ));
                }
                cursor
                    .read_u32_le()
                    .map_err(insufficient_data("<unused_u32>"))?;
                cursor
                    .read_u64_le()
                    .map_err(insufficient_data("theta_long"))?;
            }
            return Ok(Self::from_compact_state(CompactSketchState::empty(
                expected_seed_hash,
            )));
        }

        check_seed_hash(
            expected_seed_hash,
            seed_hash,
            "deserialized CompactThetaSketch v3",
            ErrorKind::InvalidData,
        )?;
        let mut theta = MAX_THETA;
        let num_entries = if pre_longs == 1 {
            1
        } else {
            let num_entries = cursor
                .read_u32_le()
                .map_err(insufficient_data("num_entries"))?;
            cursor
                .read_u32_le()
                .map_err(insufficient_data("<unused_u32>"))?;
            if pre_longs > 2 {
                theta = Self::deserialize_theta(
                    cursor
                        .read_u64_le()
                        .map_err(insufficient_data("theta_long"))?,
                )?;
            }
            num_entries
        };
        let ordered = (flags & FLAGS_IS_ORDERED) != 0;
        let entries = Self::read_entries(cursor, num_entries as usize, theta, ordered)?;
        Ok(Self::from_compact_state(CompactSketchState::non_empty(
            entries, theta, seed_hash, ordered,
        )))
    }

    fn deserialize_v4(
        pre_longs: u8,
        cursor: &mut BytesReader<'_>,
        expected_seed_hash: u16,
    ) -> Result<Self, Error> {
        if pre_longs > 2 {
            return Err(Error::invalid_preamble_longs(&[1, 2], pre_longs));
        }
        let entry_bits = cursor.read_u8().map_err(insufficient_data("entry_bits"))?;
        let num_entries_bytes = cursor.read_u8().map_err(insufficient_data("num_entries"))?;
        if num_entries_bytes > size_of::<u32>() as u8 {
            return Err(Error::deserial(format!(
                "Theta entry count uses too many bytes: {num_entries_bytes}"
            )));
        }
        let flags = cursor.read_u8().map_err(insufficient_data("flags"))?;
        let ordered = (flags & FLAGS_IS_ORDERED) != 0;
        if !ordered {
            return Err(Error::deserial(
                "corrupted: Theta v4 sketch must be ordered",
            ));
        }
        let seed_hash = cursor
            .read_u16_le()
            .map_err(insufficient_data("seed_hash"))?;
        let empty = (flags & FLAGS_IS_EMPTY) != 0;
        if !empty {
            check_seed_hash(
                expected_seed_hash,
                seed_hash,
                "deserialized CompactThetaSketch v4",
                ErrorKind::InvalidData,
            )?;
        }
        let theta = if pre_longs > 1 {
            Self::deserialize_theta(
                cursor
                    .read_u64_le()
                    .map_err(insufficient_data("theta_long"))?,
            )?
        } else {
            MAX_THETA
        };

        // unpack num_entries
        let mut num_entries = 0usize;
        for i in 0..num_entries_bytes {
            let entry_count_byte = cursor
                .read_u8()
                .map_err(insufficient_data("num_entries_byte"))?;
            num_entries |= (entry_count_byte as usize) << ((i as usize) << 3);
        }
        if empty && num_entries != 0 {
            return Err(Error::deserial(
                "empty Theta v4 sketch has nonzero num_entries",
            ));
        }
        if num_entries > 0 && !(1..=63).contains(&entry_bits) {
            return Err(Error::deserial(format!(
                "Theta entry width must be in [1, 63], got {entry_bits}"
            )));
        }
        let required_bytes = num_entries
            .checked_mul(entry_bits as usize)
            .and_then(|bits| bits.checked_add(7))
            .map(|bits| bits / 8)
            .ok_or_else(|| Error::deserial("Theta compressed payload length overflows"))?;
        let payload = cursor
            .read_slice(required_bytes)
            .map_err(insufficient_data("Theta compressed entries"))?;
        let entries = unpack_deltas(payload, num_entries, entry_bits, theta)?;

        let compact_state = if empty {
            CompactSketchState::empty(expected_seed_hash)
        } else {
            CompactSketchState::non_empty(entries, theta, seed_hash, ordered)
        };
        Ok(Self::from_compact_state(compact_state))
    }

    /// Returns an estimate of the sketch's memory usage in bytes.
    pub fn estimated_size(&self) -> usize {
        self.compact_state.retained_entries_capacity() * size_of::<u64>()
    }
}

impl Deserializer<CompactThetaSketch> for SeededDeserializer {
    fn deserialize(self, bytes: &[u8]) -> Result<CompactThetaSketch, Error> {
        BytesReader::decode_complete(bytes, "Theta", |cursor| {
            CompactThetaSketch::deserialize_inner(cursor, self.seed())
        })
    }
}

impl FrameDeserializer<CompactThetaSketch> for SeededDeserializer {
    fn deserialize_frame(self, bytes: &[u8]) -> Result<(CompactThetaSketch, &[u8]), Error> {
        BytesReader::decode_frame(bytes, |cursor| {
            CompactThetaSketch::deserialize_inner(cursor, self.seed())
        })
    }
}

/// Builder for [`ThetaSketch`].
///
/// Configuration is stored without validation and checked when [`build()`](Self::build) is called.
#[derive(Debug, Clone)]
pub struct ThetaSketchBuilder {
    lg_k: u8,
    resize_factor: ResizeFactor,
    sampling_probability: f32,
    seed: u64,
}

impl Default for ThetaSketchBuilder {
    fn default() -> Self {
        Self {
            lg_k: DEFAULT_LG_K,
            resize_factor: ResizeFactor::X8,
            sampling_probability: 1.0,
            seed: DEFAULT_UPDATE_SEED,
        }
    }
}

impl ThetaSketchBuilder {
    /// Sets `lg_k`, the base-2 logarithm of the nominal capacity.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::theta::ThetaSketchBuilder;
    ///
    /// let sketch = ThetaSketchBuilder::default().lg_k(12).build().unwrap();
    /// assert_eq!(sketch.lg_k(), 12);
    /// ```
    pub fn lg_k(mut self, lg_k: u8) -> Self {
        self.lg_k = lg_k;
        self
    }

    /// Sets the resize factor.
    pub fn resize_factor(mut self, factor: ResizeFactor) -> Self {
        self.resize_factor = factor;
        self
    }

    /// Sets the sampling probability.
    ///
    /// The sampling probability controls the fraction of hashed values that are retained.
    /// It must be greater than `0.0` to ensure valid theta values for bound calculations.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::theta::ThetaSketchBuilder;
    ///
    /// ThetaSketchBuilder::default()
    ///     .sampling_probability(0.5)
    ///     .build()
    ///     .unwrap();
    /// ```
    pub fn sampling_probability(mut self, probability: f32) -> Self {
        self.sampling_probability = probability;
        self
    }

    /// Sets the hash seed.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::theta::ThetaSketchBuilder;
    ///
    /// ThetaSketchBuilder::default().seed(7).build().unwrap();
    /// ```
    pub fn seed(mut self, seed: u64) -> Self {
        self.seed = seed;
        self
    }

    /// Builds the [`ThetaSketch`].
    ///
    /// # Errors
    ///
    /// Returns an error if `lg_k` is outside `[5, 26]`, `sampling_probability` is outside
    /// `(0.0, 1.0]`, or the computed seed hash is zero.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::theta::ThetaSketchBuilder;
    ///
    /// ThetaSketchBuilder::default().lg_k(10).build().unwrap();
    /// ```
    pub fn build(self) -> Result<ThetaSketch, Error> {
        let table = ThetaHashTable::new(
            self.lg_k,
            self.resize_factor,
            self.sampling_probability,
            self.seed,
        )?;

        Ok(ThetaSketch {
            table,
            is_empty: true,
        })
    }
}

fn unpack_deltas(
    payload: &[u8],
    num_entries: usize,
    entry_bits: u8,
    theta: u64,
) -> Result<Vec<u64>, Error> {
    let bits = entry_bits as usize;
    let window_bytes = if bits <= 56 { 8 } else { 16 };
    let fast = if payload.len() >= window_bytes {
        (((payload.len() - window_bytes) * 8 + 7) / bits + 1).min(num_entries)
    } else {
        0
    };
    let mut entries = vec![0u64; num_entries];
    let mut previous = 0u64;
    let mut accept = |slot: &mut u64, delta: u64| -> Result<(), Error> {
        if delta == 0 {
            return Err(Error::deserial(
                "corrupted: zero delta in compressed Theta sketch",
            ));
        }
        let value = previous
            .checked_add(delta)
            .ok_or_else(|| Error::deserial("Theta entry delta overflows"))?;
        if value >= theta {
            return Err(Error::deserial("corrupted: invalid retained hash value"));
        }
        previous = value;
        *slot = value;
        Ok(())
    };
    let (head, tail) = entries.split_at_mut(fast);
    if bits <= 56 {
        for (i, slot) in head.iter_mut().enumerate() {
            let pos = i * bits;
            let window = u64::from_be_bytes(payload[pos >> 3..(pos >> 3) + 8].try_into().unwrap());
            accept(slot, (window << (pos & 7)) >> (64 - bits))?;
        }
    } else {
        for (i, slot) in head.iter_mut().enumerate() {
            let pos = i * bits;
            let window =
                u128::from_be_bytes(payload[pos >> 3..(pos >> 3) + 16].try_into().unwrap());
            accept(slot, ((window << (pos & 7)) >> (128 - bits)) as u64)?;
        }
    }
    for (i, slot) in tail.iter_mut().enumerate() {
        let pos = (fast + i) * bits;
        let rest = &payload[pos >> 3..];
        let mut window = [0u8; 16];
        let len = rest.len().min(16);
        window[..len].copy_from_slice(&rest[..len]);
        accept(
            slot,
            ((u128::from_be_bytes(window) << (pos & 7)) >> (128 - bits)) as u64,
        )?;
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_theta_compressed_round_trip_every_entry_width() {
        let seed_hash = compute_seed_hash(DEFAULT_UPDATE_SEED, ErrorKind::InvalidArgument).unwrap();
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        for width in 1..=63u32 {
            for count in [2usize, 3, 7, 8, 9, 15, 16, 17, 63, 64, 65, 300] {
                let top = 1u64 << (width - 1);
                let budget = ((MAX_THETA - 1 - top) / count as u64)
                    .min((top << 1) - 1)
                    .max(1);
                let mut hashes = Vec::with_capacity(count);
                let mut deltas = Vec::with_capacity(count);
                let mut previous = 0u64;
                for i in 0..count {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    let delta = if i == count / 2 {
                        top
                    } else {
                        1 + state % budget
                    };
                    previous += delta;
                    deltas.push(delta);
                    hashes.push(previous);
                }
                let compact = CompactThetaSketch::from_compact_state(
                    CompactSketchState::non_empty(hashes.clone(), MAX_THETA, seed_hash, true),
                );
                let bytes = compact.serialize_compressed();

                let mut expected = vec![0u8; (count * width as usize).div_ceil(8)];
                for (i, delta) in deltas.iter().enumerate() {
                    for b in 0..width as usize {
                        if delta >> (width as usize - 1 - b) & 1 == 1 {
                            let bit = i * width as usize + b;
                            expected[bit / 8] |= 0x80 >> (bit % 8);
                        }
                    }
                }
                assert_eq!(bytes[3], width as u8, "width {width}, count {count}");
                assert!(bytes.ends_with(&expected), "width {width}, count {count}");

                let decoded = CompactThetaSketch::deserialize(&bytes).unwrap();
                assert_eq!(
                    decoded.retained_hashes(),
                    &hashes[..],
                    "width {width}, count {count}"
                );
            }
        }
    }
}
