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
use std::hash::Hash;

use crate::aod::hash_table::AodHashTable;
use crate::aod::hash_table::AodIter;
use crate::aod::policy::ArrayOfNumbersValue;
use crate::aod::policy::check_num_values;
use crate::aod::serialization::deserialize_compact;
use crate::aod::serialization::serialize_compact;
use crate::codec::BytesReader;
use crate::codec::Deserializer;
use crate::codec::FrameDeserializer;
use crate::codec::SeededDeserializer;
use crate::common::NumStdDev;
use crate::common::ResizeFactor;
use crate::error::Error;
use crate::hash::DEFAULT_UPDATE_SEED;
use crate::thetafamily::common;
use crate::thetafamily::common::constants::DEFAULT_LG_K;
use crate::thetafamily::common::constants::MAX_THETA;
use crate::thetafamily::common::sort::sort_by_hash_key;

/// A retained hash key and its associated slice of numeric values.
///
/// Use `ArrayOfNumbersEntry<'a, f64>` for `ArrayOfDoubles` entries.
#[doc(alias = "ArrayOfDoublesEntry")]
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ArrayOfNumbersEntry<'a, T> {
    hash: u64,
    values: &'a [T],
}

impl<'a, T> ArrayOfNumbersEntry<'a, T> {
    #[inline]
    pub(super) fn new(hash: u64, values: &'a [T]) -> Self {
        Self { hash, values }
    }

    /// Returns the 63-bit MurmurHash3 key hash for this entry.
    #[inline]
    pub fn hash(&self) -> u64 {
        self.hash
    }

    /// Returns the summary values associated with this entry's key.
    #[inline]
    pub fn values(&self) -> &'a [T] {
        self.values
    }
}

/// Read-only view of a mutable or compact ArrayOfNumbers sketch.
///
/// Accepted by [`ArrayOfNumbersUnion`](crate::aod::ArrayOfNumbersUnion),
/// [`ArrayOfNumbersIntersection`](crate::aod::ArrayOfNumbersIntersection), and
/// [`ArrayOfNumbersANotB`](crate::aod::ArrayOfNumbersANotB).
///
/// Use `ArrayOfNumbersSketchView<'a, f64>` for `ArrayOfDoubles` views.
#[doc(alias = "ArrayOfDoublesSketchView")]
pub struct ArrayOfNumbersSketchView<'a, T> {
    pub(super) table: Option<&'a AodHashTable<T>>,
    pub(super) keys: &'a [u64],
    pub(super) values: &'a [T],
    num_retained: usize,
    theta: u64,
    seed_hash: u16,
    num_values: u8,
    is_empty: bool,
    is_ordered: bool,
}

impl<T> fmt::Debug for ArrayOfNumbersSketchView<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ArrayOfNumbersSketchView")
            .field("seed_hash", &self.seed_hash)
            .field("num_values", &self.num_values)
            .field("is_empty", &self.is_empty)
            .field("is_ordered", &self.is_ordered)
            .field("num_retained", &self.num_retained)
            .field("theta64", &self.theta)
            .finish()
    }
}

impl<T> Clone for ArrayOfNumbersSketchView<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for ArrayOfNumbersSketchView<'_, T> {}

impl<'a, T: ArrayOfNumbersValue> ArrayOfNumbersSketchView<'a, T> {
    /// Returns the number of numeric values associated with each key.
    #[inline]
    pub fn num_values(&self) -> u8 {
        self.num_values
    }

    /// Returns the 16-bit seed hash.
    #[inline]
    pub fn seed_hash(&self) -> u16 {
        self.seed_hash
    }

    /// Returns `true` if the viewed sketch is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.is_empty
    }

    /// Returns `true` if the viewed sketch is in estimation mode.
    #[inline]
    pub fn is_estimation_mode(&self) -> bool {
        !self.is_empty && self.theta < MAX_THETA
    }

    /// Returns `true` if retained entries are ordered by ascending hash.
    #[inline]
    pub fn is_ordered(&self) -> bool {
        self.is_ordered
    }

    /// Returns the number of retained entries.
    #[inline]
    pub fn num_retained(&self) -> usize {
        self.num_retained
    }

    /// Returns theta as a `u64` threshold.
    #[inline]
    pub fn theta64(&self) -> u64 {
        self.theta
    }

    /// Returns theta as a fraction in `[0.0, 1.0]`.
    #[inline]
    pub fn theta(&self) -> f64 {
        common::theta_fraction(self.theta)
    }

    /// Returns the cardinality estimate.
    pub fn estimate(&self) -> f64 {
        common::estimate(self.num_retained(), self.theta64())
    }

    /// Returns an iterator over retained entries.
    pub fn iter(self) -> impl Iterator<Item = ArrayOfNumbersEntry<'a, T>> + 'a {
        AodIter::new(self.keys, self.values, self.num_values, self.num_retained)
    }

    /// Returns the approximate lower error bound for `num_std_dev`.
    pub fn lower_bound(&self, num_std_dev: NumStdDev) -> f64 {
        common::lower_bound(self.num_retained(), self.theta64(), num_std_dev)
    }

    /// Returns the approximate upper error bound for `num_std_dev`.
    pub fn upper_bound(&self, num_std_dev: NumStdDev) -> f64 {
        common::upper_bound(self.num_retained(), self.theta64(), num_std_dev)
    }

    /// Returns a compact sketch containing entries whose values satisfy `predicate`.
    ///
    /// The source sketch is unchanged. If `ordered` is `true`, the result is sorted by ascending
    /// hash. An already ordered input remains ordered even when `ordered` is `false`.
    ///
    /// For a subset estimate, use a predicate that depends on the values independently of
    /// iteration order. Compaction can change the order in which values are visited.
    ///
    /// The result preserves the source's seed hash, theta, and number of values per key.
    /// If no retained entries match, an exact sketch produces an empty result. A sampled
    /// sketch stays in estimation mode because unsampled keys may match.
    pub fn filter(
        self,
        mut predicate: impl FnMut(&[T]) -> bool,
        ordered: bool,
    ) -> CompactArrayOfNumbersSketch<T> {
        let mut hashes = Vec::new();
        let mut values = Vec::new();
        for entry in self.iter() {
            if predicate(entry.values()) {
                hashes.push(entry.hash());
                values.extend_from_slice(entry.values());
            }
        }

        let theta = self.theta64();
        let seed_hash = self.seed_hash();
        let num_values = self.num_values();
        if hashes.is_empty() && theta == MAX_THETA {
            return CompactArrayOfNumbersSketch::empty(seed_hash, num_values);
        }
        CompactArrayOfNumbersSketch::compact_non_empty(
            hashes,
            values,
            theta,
            seed_hash,
            num_values,
            self.is_ordered,
            ordered,
        )
    }
}

/// Mutable ArrayOfNumbers sketch for summarizing streams of keyed numeric vectors.
///
/// Retained hashes and their fixed-width numeric arrays are stored in contiguous buffers without
/// per-entry heap allocations.
///
/// Use `ArrayOfNumbersSketch<f64>` for `ArrayOfDoubles` sketches.
///
/// # Examples
///
/// ```
/// use datasketches::aod::ArrayOfNumbersSketchBuilder;
///
/// let mut sketch = ArrayOfNumbersSketchBuilder::default()
///     .num_values(2)
///     .build::<f64>()?;
/// sketch.update("user-1", [1.0, 25.0])?;
/// sketch.update("user-1", [1.0, 15.0])?;
/// assert_eq!(sketch.num_retained(), 1);
/// assert_eq!(sketch.iter().next().unwrap().values(), &[2.0, 40.0]);
/// # Ok::<(), datasketches::error::Error>(())
/// ```
#[doc(alias("ArrayOfDoublesSketch", "ArrayOfDoublesUpdatableSketch"))]
#[derive(Clone)]
pub struct ArrayOfNumbersSketch<T> {
    table: AodHashTable<T>,
    // Public emptiness tracks accepted update calls, not retained entries: sampling may screen
    // all.
    is_empty: bool,
}

impl<T: ArrayOfNumbersValue> fmt::Debug for ArrayOfNumbersSketch<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ArrayOfNumbersSketch")
            .field("lg_k", &self.lg_k())
            .field("seed_hash", &self.seed_hash())
            .field("num_values", &self.num_values())
            .field("is_empty", &self.is_empty)
            .field("is_estimation_mode", &self.is_estimation_mode())
            .field("num_retained", &self.num_retained())
            .field("theta64", &self.theta64())
            .field("estimate", &self.estimate())
            .finish()
    }
}

impl<T: ArrayOfNumbersValue> ArrayOfNumbersSketch<T> {
    /// Returns a read-only view accepted by ArrayOfNumbers set operations.
    pub fn as_view(&self) -> ArrayOfNumbersSketchView<'_, T> {
        let slots = self.table.slots();
        ArrayOfNumbersSketchView {
            table: Some(&self.table),
            keys: &slots.keys,
            values: &slots.values,
            num_retained: self.table.num_retained(),
            theta: self.theta64(),
            seed_hash: self.table.seed_hash(),
            num_values: slots.num_values,
            is_empty: self.is_empty,
            is_ordered: false,
        }
    }

    /// Updates the sketch with a key and its numeric values.
    ///
    /// Values are added element by element when `key` is already retained. Updates screened out by
    /// theta leave retained summaries unchanged.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` without modifying the sketch if `values.as_ref().len()` does not
    /// equal [`num_values`](Self::num_values).
    pub fn update(&mut self, key: impl Hash, values: impl AsRef<[T]>) -> Result<(), Error> {
        let values = values.as_ref();
        check_num_values(self.table.num_values(), values.len(), "sketch update")?;
        self.is_empty = false;
        let hash = self.table.hash(key);
        self.table.insert_or_add(hash, values);
        Ok(())
    }

    /// Returns the number of numeric values associated with each key.
    #[inline]
    pub fn num_values(&self) -> u8 {
        self.table.num_values()
    }

    /// Returns the cardinality estimate.
    pub fn estimate(&self) -> f64 {
        self.as_view().estimate()
    }

    /// Returns theta as a fraction in `[0.0, 1.0]`.
    #[inline]
    pub fn theta(&self) -> f64 {
        common::theta_fraction(self.theta64())
    }

    /// Returns theta as a `u64` threshold.
    ///
    /// An empty sketch reports `MAX_THETA` even when built with a sampling probability below `1.0`.
    #[inline]
    pub fn theta64(&self) -> u64 {
        if self.is_empty {
            MAX_THETA
        } else {
            self.table.retention_theta()
        }
    }

    /// Returns the 16-bit seed hash.
    #[inline]
    pub fn seed_hash(&self) -> u16 {
        self.table.seed_hash()
    }

    /// Returns `true` if the sketch is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.is_empty
    }

    /// Returns `true` if the sketch is in estimation mode.
    #[inline]
    pub fn is_estimation_mode(&self) -> bool {
        !self.is_empty && self.table.retention_theta() < MAX_THETA
    }

    /// Returns the number of retained entries.
    #[inline]
    pub fn num_retained(&self) -> usize {
        self.table.num_retained()
    }

    /// Returns the configured `lg_k`.
    #[inline]
    pub fn lg_k(&self) -> u8 {
        self.table.lg_nom_size()
    }

    /// Trims the sketch to the nominal capacity `1 << lg_k`.
    pub fn trim(&mut self) {
        self.table.trim();
    }

    /// Resets the sketch to its initial empty state while preserving configuration.
    pub fn reset(&mut self) {
        self.table.reset();
        self.is_empty = true;
    }

    /// Returns an iterator over retained entries.
    pub fn iter(&self) -> impl Iterator<Item = ArrayOfNumbersEntry<'_, T>> + '_ {
        self.table.iter()
    }

    /// Returns the approximate lower error bound for `num_std_dev`.
    pub fn lower_bound(&self, num_std_dev: NumStdDev) -> f64 {
        self.as_view().lower_bound(num_std_dev)
    }

    /// Returns the approximate upper error bound for `num_std_dev`.
    pub fn upper_bound(&self, num_std_dev: NumStdDev) -> f64 {
        self.as_view().upper_bound(num_std_dev)
    }

    /// Returns an estimate of heap memory usage in bytes.
    pub fn estimated_size(&self) -> usize {
        self.table.estimated_size()
    }

    /// Returns this sketch in compact, immutable form.
    ///
    /// If `ordered` is `true`, retained entries are sorted by ascending hash.
    #[must_use = "compact returns a new compact sketch without modifying this sketch"]
    pub fn compact(&self, ordered: bool) -> CompactArrayOfNumbersSketch<T> {
        if self.is_empty {
            debug_assert_eq!(self.num_retained(), 0);
            CompactArrayOfNumbersSketch::empty(self.seed_hash(), self.num_values())
        } else {
            self.table.to_non_empty_compact(ordered)
        }
    }
}

impl<'a, T: ArrayOfNumbersValue> From<&'a ArrayOfNumbersSketch<T>>
    for ArrayOfNumbersSketchView<'a, T>
{
    fn from(sketch: &'a ArrayOfNumbersSketch<T>) -> Self {
        sketch.as_view()
    }
}

/// Compact, immutable ArrayOfNumbers sketch backed by contiguous hash and value arrays.
///
/// Use `CompactArrayOfNumbersSketch<f64>` for compact `ArrayOfDoubles` sketches.
#[doc(alias("CompactArrayOfDoublesSketch", "ArrayOfDoublesCompactSketch"))]
#[derive(Clone)]
pub struct CompactArrayOfNumbersSketch<T> {
    is_empty: bool,
    is_ordered: bool,
    seed_hash: u16,
    theta: u64,
    num_values: u8,
    pub(super) hashes: Vec<u64>,
    pub(super) values: Vec<T>,
}

impl<T: ArrayOfNumbersValue> CompactArrayOfNumbersSketch<T> {
    pub(super) fn empty(seed_hash: u16, num_values: u8) -> Self {
        Self {
            is_empty: true,
            is_ordered: true,
            seed_hash,
            theta: MAX_THETA,
            num_values,
            hashes: Vec::new(),
            values: Vec::new(),
        }
    }

    pub(super) fn from_raw_parts(
        is_empty: bool,
        is_ordered: bool,
        seed_hash: u16,
        theta: u64,
        num_values: u8,
        hashes: Vec<u64>,
        values: Vec<T>,
    ) -> Self {
        debug_assert_eq!(values.len(), hashes.len() * usize::from(num_values));
        debug_assert!(!is_empty || (hashes.is_empty() && theta == MAX_THETA && is_ordered));
        Self {
            is_empty,
            is_ordered,
            seed_hash,
            theta,
            num_values,
            hashes,
            values,
        }
    }

    pub(super) fn compact_non_empty(
        hashes: Vec<u64>,
        values: Vec<T>,
        theta: u64,
        seed_hash: u16,
        num_values: u8,
        already_ordered: bool,
        ordered: bool,
    ) -> Self {
        let stride = usize::from(num_values);
        assert_eq!(values.len(), hashes.len() * stride);
        let is_ordered = ordered || already_ordered || (hashes.len() == 1 && theta == MAX_THETA);
        if ordered && !already_ordered && hashes.len() > 1 {
            let mut pairs: Vec<_> = hashes
                .iter()
                .enumerate()
                .map(|(slot, &hash)| (hash, slot as u32))
                .collect();
            sort_by_hash_key(&mut pairs, |&(hash, _)| hash);
            let mut sorted_hashes = Vec::with_capacity(hashes.len());
            let mut sorted_values = Vec::with_capacity(values.len());
            for (hash, slot) in pairs {
                let start = slot as usize * stride;
                sorted_hashes.push(hash);
                sorted_values.extend_from_slice(&values[start..start + stride]);
            }
            return Self::from_raw_parts(
                false,
                is_ordered,
                seed_hash,
                theta,
                num_values,
                sorted_hashes,
                sorted_values,
            );
        }
        Self::from_raw_parts(
            false, is_ordered, seed_hash, theta, num_values, hashes, values,
        )
    }

    /// Returns a read-only view accepted by ArrayOfNumbers set operations.
    pub fn as_view(&self) -> ArrayOfNumbersSketchView<'_, T> {
        ArrayOfNumbersSketchView {
            table: None,
            keys: &self.hashes,
            values: &self.values,
            num_retained: self.hashes.len(),
            theta: self.theta,
            seed_hash: self.seed_hash,
            num_values: self.num_values,
            is_empty: self.is_empty,
            is_ordered: self.is_ordered,
        }
    }

    /// Returns the number of numeric values associated with each key.
    #[inline]
    pub fn num_values(&self) -> u8 {
        self.num_values
    }

    /// Returns the cardinality estimate.
    pub fn estimate(&self) -> f64 {
        self.as_view().estimate()
    }

    /// Returns theta as a fraction in `[0.0, 1.0]`.
    #[inline]
    pub fn theta(&self) -> f64 {
        common::theta_fraction(self.theta)
    }

    /// Returns theta as a `u64` threshold.
    #[inline]
    pub fn theta64(&self) -> u64 {
        self.theta
    }

    /// Returns `true` if the sketch is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.is_empty
    }

    /// Returns `true` if the sketch is in estimation mode.
    #[inline]
    pub fn is_estimation_mode(&self) -> bool {
        !self.is_empty && self.theta < MAX_THETA
    }

    /// Returns the number of retained entries.
    #[inline]
    pub fn num_retained(&self) -> usize {
        self.hashes.len()
    }

    /// Returns `true` if retained entries are ordered by ascending hash.
    #[inline]
    pub fn is_ordered(&self) -> bool {
        self.is_ordered
    }

    /// Returns the 16-bit seed hash.
    #[inline]
    pub fn seed_hash(&self) -> u16 {
        self.seed_hash
    }

    /// Returns an iterator over retained entries.
    pub fn iter(&self) -> impl Iterator<Item = ArrayOfNumbersEntry<'_, T>> + '_ {
        AodIter::new(
            &self.hashes,
            &self.values,
            self.num_values,
            self.hashes.len(),
        )
    }

    /// Returns the approximate lower error bound for `num_std_dev`.
    pub fn lower_bound(&self, num_std_dev: NumStdDev) -> f64 {
        self.as_view().lower_bound(num_std_dev)
    }

    /// Returns the approximate upper error bound for `num_std_dev`.
    pub fn upper_bound(&self, num_std_dev: NumStdDev) -> f64 {
        self.as_view().upper_bound(num_std_dev)
    }

    /// Returns an estimate of heap memory usage in bytes.
    pub fn estimated_size(&self) -> usize {
        self.hashes.capacity() * size_of::<u64>() + self.values.capacity() * size_of::<T>()
    }

    /// Serializes this sketch into bytes in the compact ArrayOfNumbers binary format.
    ///
    /// The serialized data can be read by other DataSketches implementations when both sides use
    /// the same element type `T`. Compact images do not tag `T`. DataSketches Java supports only
    /// `f64` with `num_values` in `1..=127`; DataSketches C++ and Go also support `f32` and
    /// `num_values` in `128..=255`. Empty sketches serialize with a zero seed hash.
    pub fn serialize(&self) -> Vec<u8> {
        serialize_compact(self)
    }

    /// Deserializes a compact ArrayOfNumbers sketch using the default hash seed.
    ///
    /// The input slice must contain exactly one serialized image. Use [`Self::deserialize_frame`]
    /// to decode a single frame from a concatenated or padded buffer, or [`Self::deserialize_with`]
    /// and [`Self::deserialize_frame_with`] with [`SeededDeserializer`] to supply
    /// a custom hash seed.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the image is
    /// truncated, malformed, violates the sketch's invariants, or contains trailing bytes. For
    /// non-empty images, the stored seed hash must match the default seed hash.
    ///
    /// # Cross-language compatibility
    ///
    /// Also accepts data serialized by other DataSketches implementations when encoded
    /// in the compact ArrayOfNumbers format (`sketch_type = 3`) and both sides use the same
    /// element type `T`. Compact images do not tag `T`, so `T` must match the serialized values.
    /// DataSketches Java supports only `f64` with `num_values` in `1..=127`; DataSketches C++
    /// and Go also support `f32` and `num_values` in `128..=255`. DataSketches Java's updatable
    /// (`sketch_type = 2`) and union (`sketch_type = 4`) images must be compacted via `.compact()`
    /// or `.getResult()` before exchange.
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
    /// Empty sketches use the supplied seed hash regardless of the stored hash.
    ///
    /// # Errors
    ///
    /// Returns any error produced by `deserializer`. The built-in deserializer returns
    /// [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the image is truncated,
    /// malformed, violates the sketch's invariants, or contains trailing bytes. The supplied seed's
    /// 16-bit hash must be nonzero and match any seed hash validated by the format.
    ///
    /// # Cross-language compatibility
    ///
    /// Also accepts data serialized by other DataSketches implementations when the deserializer
    /// supports the compact ArrayOfNumbers format (`sketch_type = 3`) and both sides use the same
    /// element type `T`. Compact images do not tag `T`, so `T` must match the serialized values.
    /// DataSketches Java supports only `f64` with `num_values` in `1..=127`; DataSketches C++ and
    /// Go also support `f32` and `num_values` in `128..=255`. Call `.compact()` on DataSketches
    /// Java updatable sketches or `.getResult()` on unions before exchange.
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
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the leading
    /// frame is truncated, malformed, or violates the sketch's invariants. For non-empty images,
    /// the stored seed hash must match the default seed hash.
    ///
    /// # Cross-language compatibility
    ///
    /// Compact frames do not tag the element type `T`, so `T` must match the serialized values. The
    /// decoder reads `num_retained * num_values * size_of::<T>()` value bytes. For a non-empty
    /// frame, using the wrong element width shifts the start of the returned remainder slice if
    /// decoding succeeds. See [`Self::deserialize`] for cross-language format requirements.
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
    /// Empty sketches use the supplied seed hash regardless of the stored hash.
    ///
    /// # Errors
    ///
    /// Returns any error produced by `deserializer`. The built-in deserializer returns
    /// [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the leading frame is
    /// truncated, malformed, or violates the sketch's invariants. The supplied seed's 16-bit hash
    /// must be nonzero and match any seed hash validated by the format.
    ///
    /// # Cross-language compatibility
    ///
    /// Compact frames do not tag the element type `T`, so `T` must match the serialized values. The
    /// decoder reads `num_retained * num_values * size_of::<T>()` value bytes. For a non-empty
    /// frame, using the wrong element width shifts the start of the returned remainder slice if
    /// decoding succeeds. See [`Self::deserialize_with`] for cross-language format requirements.
    pub fn deserialize_frame_with<D: FrameDeserializer<Self>>(
        bytes: &[u8],
        deserializer: D,
    ) -> Result<(Self, &[u8]), Error> {
        deserializer.deserialize_frame(bytes)
    }

    fn deserialize_inner(cursor: &mut BytesReader<'_>, seed: u64) -> Result<Self, Error> {
        deserialize_compact(cursor, seed)
    }
}

impl<T: ArrayOfNumbersValue> Deserializer<CompactArrayOfNumbersSketch<T>> for SeededDeserializer {
    fn deserialize(self, bytes: &[u8]) -> Result<CompactArrayOfNumbersSketch<T>, Error> {
        BytesReader::decode_complete(bytes, "ArrayOfNumbers", |cursor| {
            CompactArrayOfNumbersSketch::deserialize_inner(cursor, self.seed())
        })
    }
}

impl<T: ArrayOfNumbersValue> FrameDeserializer<CompactArrayOfNumbersSketch<T>>
    for SeededDeserializer
{
    fn deserialize_frame(
        self,
        bytes: &[u8],
    ) -> Result<(CompactArrayOfNumbersSketch<T>, &[u8]), Error> {
        BytesReader::decode_frame(bytes, |cursor| {
            CompactArrayOfNumbersSketch::deserialize_inner(cursor, self.seed())
        })
    }
}

impl<T: ArrayOfNumbersValue> fmt::Debug for CompactArrayOfNumbersSketch<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompactArrayOfNumbersSketch")
            .field("seed_hash", &self.seed_hash)
            .field("num_values", &self.num_values)
            .field("is_empty", &self.is_empty)
            .field("is_ordered", &self.is_ordered)
            .field("is_estimation_mode", &self.is_estimation_mode())
            .field("num_retained", &self.num_retained())
            .field("theta64", &self.theta)
            .field("estimate", &self.estimate())
            .finish()
    }
}

impl<'a, T: ArrayOfNumbersValue> From<&'a CompactArrayOfNumbersSketch<T>>
    for ArrayOfNumbersSketchView<'a, T>
{
    fn from(sketch: &'a CompactArrayOfNumbersSketch<T>) -> Self {
        sketch.as_view()
    }
}

/// Builder for [`ArrayOfNumbersSketch`].
///
/// Configuration is stored without validation and checked when [`build`](Self::build) is called.
///
/// Use `build::<f64>()` to build an `ArrayOfDoubles` sketch.
#[doc(alias("ArrayOfDoublesSketchBuilder", "ArrayOfDoublesUpdatableSketchBuilder"))]
#[derive(Debug, Clone)]
pub struct ArrayOfNumbersSketchBuilder {
    lg_k: u8,
    resize_factor: ResizeFactor,
    sampling_probability: f32,
    seed: u64,
    num_values: u8,
}

impl Default for ArrayOfNumbersSketchBuilder {
    fn default() -> Self {
        Self {
            lg_k: DEFAULT_LG_K,
            resize_factor: ResizeFactor::X8,
            sampling_probability: 1.0,
            seed: DEFAULT_UPDATE_SEED,
            num_values: 1,
        }
    }
}

impl ArrayOfNumbersSketchBuilder {
    /// Sets `lg_k`, the base-2 logarithm of the nominal capacity (`4..=26`).
    pub fn lg_k(mut self, lg_k: u8) -> Self {
        self.lg_k = lg_k;
        self
    }

    /// Sets the hash-table resize factor.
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

    /// Sets the number of numeric values associated with each key (`1..=255`).
    pub fn num_values(mut self, num_values: u8) -> Self {
        self.num_values = num_values;
        self
    }

    /// Builds an [`ArrayOfNumbersSketch`] with element type `T`.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if `num_values` is zero, `lg_k` is outside `4..=26`,
    /// `sampling_probability` is outside `[2^-63, 1.0]`, or the computed seed hash is zero.
    pub fn build<T: ArrayOfNumbersValue>(self) -> Result<ArrayOfNumbersSketch<T>, Error> {
        let table = AodHashTable::new_aod(
            self.lg_k,
            self.resize_factor,
            self.sampling_probability,
            self.seed,
            self.num_values,
        )?;
        Ok(ArrayOfNumbersSketch {
            table,
            is_empty: true,
        })
    }
}
