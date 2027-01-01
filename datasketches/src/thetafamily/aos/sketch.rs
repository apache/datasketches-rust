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

use std::borrow::Borrow;
use std::fmt;
use std::hash::Hash;
use std::iter::FusedIterator;
use std::slice;

use crate::aos::ArrayOfStringsSummary;
use crate::aos::MAX_NUM_STRINGS;
use crate::aos::string_arr_hash;
use crate::codec::BytesReader;
use crate::codec::Deserializer;
use crate::codec::FrameDeserializer;
use crate::codec::SeededDeserializer;
use crate::common::NumStdDev;
use crate::common::ResizeFactor;
use crate::error::Error;
use crate::error::ErrorKind;
use crate::hash::DEFAULT_UPDATE_SEED;
use crate::hash::compute_seed_hash;
use crate::thetafamily::common;
use crate::thetafamily::common::constants::DEFAULT_LG_K;
use crate::thetafamily::common::constants::MAX_THETA;
use crate::thetafamily::entry::SketchView;
use crate::thetafamily::entry::a_not_b;
use crate::thetafamily::entry::hash_table::SketchHashTable;
use crate::thetafamily::entry::hash_table::SketchHashTableIter;
use crate::thetafamily::entry::intersection::IntersectionState;
use crate::thetafamily::entry::sketch_state::CompactSketchState;
use crate::thetafamily::entry::sketch_state::ThetaFamilySketchMetadata;
use crate::thetafamily::entry::tuple::TupleEntry;
use crate::thetafamily::entry::tuple::TupleHashTable;
use crate::thetafamily::entry::tuple::deserialize_compact_tuple;
use crate::thetafamily::entry::tuple::serialize_compact_uncompressed;
use crate::thetafamily::entry::union::UnionState;

fn collect_summary<V: AsRef<str>>(
    values: impl IntoIterator<Item = V>,
) -> Result<ArrayOfStringsSummary, Error> {
    let values = values
        .into_iter()
        .take(MAX_NUM_STRINGS + 1)
        .map(|value| value.as_ref().to_owned())
        .collect::<Box<[_]>>();
    ArrayOfStringsSummary::new(values)
}

/// A retained hash key and its associated array-of-strings summary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ArrayOfStringsEntry<'a> {
    inner: &'a TupleEntry<ArrayOfStringsSummary>,
}

impl<'a> ArrayOfStringsEntry<'a> {
    pub(super) fn new(inner: &'a TupleEntry<ArrayOfStringsSummary>) -> Self {
        Self { inner }
    }

    /// Returns the 63-bit key hash for this entry.
    #[inline]
    pub fn hash(&self) -> u64 {
        self.inner.hash()
    }

    /// Returns the summary associated with this entry's key.
    #[inline]
    pub fn summary(&self) -> &'a ArrayOfStringsSummary {
        self.inner.summary()
    }
}

/// Read-only view of a mutable or compact ArrayOfStrings sketch.
///
/// Accepted by [`ArrayOfStringsUnion`], [`ArrayOfStringsIntersection`], and
/// [`ArrayOfStringsANotB`].
#[derive(Clone, Copy)]
pub struct ArrayOfStringsSketchView<'a>(ArrayOfStringsSketchViewState<'a>);

#[derive(Clone, Copy)]
enum ArrayOfStringsSketchViewState<'a> {
    Mutable {
        table: &'a TupleHashTable<ArrayOfStringsSummary>,
        is_empty: bool,
    },
    Compact(&'a CompactArrayOfStringsSketch),
}

impl fmt::Debug for ArrayOfStringsSketchView<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ArrayOfStringsSketchView")
            .field("seed_hash", &self.seed_hash())
            .field("is_empty", &self.is_empty())
            .field("is_ordered", &self.is_ordered())
            .field("num_retained", &self.num_retained())
            .field("theta64", &self.theta64())
            .finish()
    }
}

enum ArrayOfStringsSketchIter<'a> {
    Mutable(SketchHashTableIter<'a, TupleEntry<ArrayOfStringsSummary>>),
    Compact(slice::Iter<'a, TupleEntry<ArrayOfStringsSummary>>),
}

impl<'a> Iterator for ArrayOfStringsSketchIter<'a> {
    type Item = &'a TupleEntry<ArrayOfStringsSummary>;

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

impl ExactSizeIterator for ArrayOfStringsSketchIter<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Mutable(iter) => iter.len(),
            Self::Compact(iter) => iter.len(),
        }
    }
}

impl FusedIterator for ArrayOfStringsSketchIter<'_> {}

impl<'a> ArrayOfStringsSketchView<'a> {
    /// Returns the 16-bit seed hash.
    #[inline]
    pub fn seed_hash(&self) -> u16 {
        match self.0 {
            ArrayOfStringsSketchViewState::Mutable { table, .. } => table.seed_hash(),
            ArrayOfStringsSketchViewState::Compact(sketch) => sketch.seed_hash(),
        }
    }

    /// Returns theta as a `u64` threshold.
    #[inline]
    pub fn theta64(&self) -> u64 {
        match self.0 {
            ArrayOfStringsSketchViewState::Mutable { table, is_empty } => {
                if is_empty {
                    MAX_THETA
                } else {
                    table.retention_theta()
                }
            }
            ArrayOfStringsSketchViewState::Compact(sketch) => sketch.theta64(),
        }
    }

    /// Returns theta as a fraction in `[0.0, 1.0]`.
    #[inline]
    pub fn theta(&self) -> f64 {
        common::theta_fraction(self.theta64())
    }

    /// Returns `true` if the viewed sketch is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        match self.0 {
            ArrayOfStringsSketchViewState::Mutable { is_empty, .. } => is_empty,
            ArrayOfStringsSketchViewState::Compact(sketch) => sketch.is_empty(),
        }
    }

    /// Returns `true` if the viewed sketch is in estimation mode.
    #[inline]
    pub fn is_estimation_mode(&self) -> bool {
        !self.is_empty() && self.theta64() < MAX_THETA
    }

    /// Returns whether retained entries are ordered by ascending hash.
    #[inline]
    pub fn is_ordered(&self) -> bool {
        match self.0 {
            ArrayOfStringsSketchViewState::Mutable { .. } => false,
            ArrayOfStringsSketchViewState::Compact(sketch) => sketch.is_ordered(),
        }
    }

    /// Returns the number of retained entries.
    #[inline]
    pub fn num_retained(&self) -> usize {
        match self.0 {
            ArrayOfStringsSketchViewState::Mutable { table, .. } => table.num_retained(),
            ArrayOfStringsSketchViewState::Compact(sketch) => sketch.num_retained(),
        }
    }

    /// Returns the cardinality estimate.
    pub fn estimate(&self) -> f64 {
        common::estimate(self.num_retained(), self.theta64())
    }

    /// Returns an iterator over retained entries.
    pub fn iter(self) -> impl Iterator<Item = ArrayOfStringsEntry<'a>> + 'a {
        self.iter_entries().map(ArrayOfStringsEntry::new)
    }

    fn iter_entries(self) -> ArrayOfStringsSketchIter<'a> {
        match self.0 {
            ArrayOfStringsSketchViewState::Mutable { table, .. } => {
                ArrayOfStringsSketchIter::Mutable(table.iter_entries())
            }
            ArrayOfStringsSketchViewState::Compact(sketch) => {
                ArrayOfStringsSketchIter::Compact(sketch.compact_state.retained_entries().iter())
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
        predicate: impl FnMut(&ArrayOfStringsSummary) -> bool,
        ordered: bool,
    ) -> CompactArrayOfStringsSketch {
        let mut predicate = predicate;
        let entries: Vec<_> = self
            .iter_entries()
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
        CompactArrayOfStringsSketch::from_compact_state(compact_state)
    }

    /// Returns the approximate lower error bound for `num_std_dev`.
    pub fn lower_bound(&self, num_std_dev: NumStdDev) -> f64 {
        common::lower_bound(self.num_retained(), self.theta64(), num_std_dev)
    }

    /// Returns the approximate upper error bound for `num_std_dev`.
    pub fn upper_bound(&self, num_std_dev: NumStdDev) -> f64 {
        common::upper_bound(self.num_retained(), self.theta64(), num_std_dev)
    }
}

impl SketchView for ArrayOfStringsSketchView<'_> {
    type Entry = TupleEntry<ArrayOfStringsSummary>;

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
        self.iter_entries()
    }

    #[inline]
    fn hash_table(&self) -> Option<&SketchHashTable<Self::Entry>> {
        match self.0 {
            ArrayOfStringsSketchViewState::Mutable { table, .. } => Some(table),
            ArrayOfStringsSketchViewState::Compact(_) => None,
        }
    }
}

impl<'a> From<&'a ArrayOfStringsSketch> for ArrayOfStringsSketchView<'a> {
    fn from(sketch: &'a ArrayOfStringsSketch) -> Self {
        Self(ArrayOfStringsSketchViewState::Mutable {
            table: &sketch.table,
            is_empty: sketch.is_empty,
        })
    }
}

impl<'a> From<&'a CompactArrayOfStringsSketch> for ArrayOfStringsSketchView<'a> {
    fn from(sketch: &'a CompactArrayOfStringsSketch) -> Self {
        Self(ArrayOfStringsSketchViewState::Compact(sketch))
    }
}

/// Mutable ArrayOfStrings sketch for summarizing streams of keyed string arrays.
///
/// Repeated updates with the same key replace the retained summary in full, so the last update
/// wins. Theta screening applies to the key hash only; screened updates leave the retained
/// summaries unchanged.
///
/// # Cross-language hashing
///
/// For cross-language use, hash keys with the wrappers in [`hash::value`](crate::hash::value):
///
/// * Use [`raw_bytes`](crate::hash::value::raw_bytes) for byte and string keys, and
///   [`canonical_float`](crate::hash::value::canonical_float) for floating-point keys.
/// * Use `i64`/`u64` for 64-bit integers and [`sign_extend`](crate::hash::value::sign_extend) for
///   narrower integers.
///
/// For multi-string keys use [`update_with_string_key`](Self::update_with_string_key), which
/// concatenates the key elements with `,` and hashes the joined string as UTF-16LE with XXH64
/// before the sketch hashes the result with its own seed.
///
/// # Cross-language compatibility
///
/// `ArrayOfStrings` retains the name of DataSketches Java's `ArrayOfStringsTupleSketch` and stores
/// UTF-8 string arrays in Rust. Its counterparts are `compact_array_of_strings_tuple_sketch` in
/// DataSketches C++ and the `ArrayOfStrings` summary in DataSketches Go. Rust requires valid UTF-8
/// for both keys and summary strings, while DataSketches C++ and Go accept arbitrary bytes in
/// summary payloads and Java replaces malformed byte sequences with `U+FFFD`. Use valid UTF-8 for
/// sketches shared across languages.
///
/// # Examples
///
/// ```
/// use datasketches::aos::ArrayOfStringsSketchBuilder;
///
/// let mut sketch = ArrayOfStringsSketchBuilder::default().build()?;
/// sketch.update("user-1", ["red", "large"])?;
/// sketch.update_with_string_key(&["user-1", "v2"], ["blue", "small"])?;
/// assert_eq!(sketch.num_retained(), 2);
/// # Ok::<(), datasketches::error::Error>(())
/// ```
#[derive(Clone)]
pub struct ArrayOfStringsSketch {
    table: TupleHashTable<ArrayOfStringsSummary>,
    is_empty: bool,
}

impl fmt::Debug for ArrayOfStringsSketch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ArrayOfStringsSketch")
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

impl ArrayOfStringsSketch {
    /// Returns a read-only view accepted by ArrayOfStrings set operations.
    pub fn as_view(&self) -> ArrayOfStringsSketchView<'_> {
        self.into()
    }

    /// Updates the sketch with a key and its string-array summary.
    ///
    /// The key is hashed with the sketch's update seed like a generic Tuple key. Repeated updates
    /// of the same key replace the retained summary in full. Updates screened out by theta leave
    /// retained summaries unchanged.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` without modifying the sketch if `values.len()` exceeds
    /// [`MAX_NUM_STRINGS`].
    pub fn update<V: AsRef<str>>(
        &mut self,
        key: impl Hash,
        values: impl IntoIterator<Item = V>,
    ) -> Result<(), Error> {
        let summary = collect_summary(values)?;
        self.update_summary(key, summary);
        Ok(())
    }

    /// Updates the sketch with a multi-string key and its string-array summary.
    ///
    /// The key elements are joined with `,` (no escaping) and hashed as UTF-16LE with XXH64 seeded
    /// `0x7A3CCA71`, then the resulting 64-bit hash is hashed again with the sketch's update seed.
    /// Keys that join to the same concatenated string, such as `["a,b"]` and `["a", "b"]`, hash
    /// identically; escape or encode commas in key elements when that ambiguity matters.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` without modifying the sketch if `values.len()` exceeds
    /// [`MAX_NUM_STRINGS`].
    pub fn update_with_string_key<S: AsRef<str>, V: AsRef<str>>(
        &mut self,
        key: impl IntoIterator<Item = S>,
        values: impl IntoIterator<Item = V>,
    ) -> Result<(), Error> {
        let summary = collect_summary(values)?;
        self.update_summary(string_arr_hash(key), summary);
        Ok(())
    }

    fn update_summary(&mut self, key: impl Hash, summary: ArrayOfStringsSummary) {
        self.table
            .update(key, ArrayOfStringsSummary::default, |existing| {
                *existing = summary
            });
        self.is_empty = false;
    }

    /// Returns the cardinality estimate.
    pub fn estimate(&self) -> f64 {
        common::estimate(self.num_retained(), self.theta64())
    }

    /// Returns theta as a fraction in `[0.0, 1.0]`.
    pub fn theta(&self) -> f64 {
        common::theta_fraction(self.theta64())
    }

    /// Returns theta as a `u64` threshold.
    ///
    /// An empty sketch reports `MAX_THETA` even when built with a sampling probability below `1.0`.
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

    /// Trims the sketch to the nominal capacity configured by `lg_k`.
    pub fn trim(&mut self) {
        self.table.trim();
    }

    /// Resets the sketch to its initial empty state while preserving configuration.
    pub fn reset(&mut self) {
        self.table.reset();
        self.is_empty = true;
    }

    /// Returns an iterator over retained entries.
    pub fn iter(&self) -> impl Iterator<Item = ArrayOfStringsEntry<'_>> + '_ {
        self.table.iter().map(ArrayOfStringsEntry::new)
    }

    /// Returns the approximate lower error bound for `num_std_dev`.
    pub fn lower_bound(&self, num_std_dev: NumStdDev) -> f64 {
        common::lower_bound(self.num_retained(), self.theta64(), num_std_dev)
    }

    /// Returns the approximate upper error bound for `num_std_dev`.
    pub fn upper_bound(&self, num_std_dev: NumStdDev) -> f64 {
        common::upper_bound(self.num_retained(), self.theta64(), num_std_dev)
    }

    /// Returns an estimate of heap memory usage in bytes.
    ///
    /// Includes the tuple hash-table overhead, the inline size of every retained entry, and the
    /// heap memory used by each retained summary's [`ArrayOfStringsSummary`] string storage.
    pub fn estimated_size(&self) -> usize {
        self.table.estimated_size()
            + self
                .iter()
                .map(|entry| entry.summary().heap_size())
                .sum::<usize>()
    }

    /// Returns this sketch in compact, immutable form.
    ///
    /// If `ordered` is `true`, retained entries are sorted by ascending hash.
    #[must_use = "compact returns a new compact sketch without modifying this sketch"]
    pub fn compact(&self, ordered: bool) -> CompactArrayOfStringsSketch {
        let compact_state = if self.is_empty() {
            debug_assert_eq!(self.num_retained(), 0);
            CompactSketchState::empty(self.seed_hash())
        } else {
            self.table.to_non_empty_compact_state(ordered)
        };
        CompactArrayOfStringsSketch::from_compact_state(compact_state)
    }
}

/// Compact, immutable ArrayOfStrings sketch backed by contiguous hash and summary arrays.
#[derive(Clone)]
pub struct CompactArrayOfStringsSketch {
    compact_state: CompactSketchState<TupleEntry<ArrayOfStringsSummary>>,
}

impl fmt::Debug for CompactArrayOfStringsSketch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompactArrayOfStringsSketch")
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

impl CompactArrayOfStringsSketch {
    fn from_compact_state(
        compact_state: CompactSketchState<TupleEntry<ArrayOfStringsSummary>>,
    ) -> Self {
        Self { compact_state }
    }

    /// Returns a read-only view accepted by ArrayOfStrings set operations.
    pub fn as_view(&self) -> ArrayOfStringsSketchView<'_> {
        self.into()
    }

    /// Returns the cardinality estimate.
    pub fn estimate(&self) -> f64 {
        common::estimate(self.num_retained(), self.theta64())
    }

    /// Returns theta as a fraction in `[0.0, 1.0]`.
    pub fn theta(&self) -> f64 {
        common::theta_fraction(self.theta64())
    }

    /// Returns theta as a `u64` threshold.
    #[inline]
    pub fn theta64(&self) -> u64 {
        self.compact_state.theta()
    }

    /// Returns `true` if the sketch is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.compact_state.is_empty()
    }

    /// Returns `true` if the sketch is in estimation mode.
    #[inline]
    pub fn is_estimation_mode(&self) -> bool {
        self.compact_state.is_estimation_mode()
    }

    /// Returns the number of retained entries.
    #[inline]
    pub fn num_retained(&self) -> usize {
        self.compact_state.retained_entries().len()
    }

    /// Returns `true` if retained entries are ordered by ascending hash.
    #[inline]
    pub fn is_ordered(&self) -> bool {
        self.compact_state.is_ordered()
    }

    /// Returns the 16-bit seed hash.
    #[inline]
    pub fn seed_hash(&self) -> u16 {
        self.compact_state.seed_hash()
    }

    /// Returns an iterator over retained entries.
    pub fn iter(&self) -> impl Iterator<Item = ArrayOfStringsEntry<'_>> + '_ {
        self.compact_state
            .retained_entries()
            .iter()
            .map(ArrayOfStringsEntry::new)
    }

    /// Returns the approximate lower error bound for `num_std_dev`.
    pub fn lower_bound(&self, num_std_dev: NumStdDev) -> f64 {
        common::lower_bound(self.num_retained(), self.theta64(), num_std_dev)
    }

    /// Returns the approximate upper error bound for `num_std_dev`.
    pub fn upper_bound(&self, num_std_dev: NumStdDev) -> f64 {
        common::upper_bound(self.num_retained(), self.theta64(), num_std_dev)
    }

    /// Returns an estimate of heap memory usage in bytes.
    ///
    /// Includes the compact entry-array overhead and the heap memory used by each retained
    /// summary's [`ArrayOfStringsSummary`] string storage.
    pub fn estimated_size(&self) -> usize {
        self.compact_state.retained_entries_capacity()
            * size_of::<TupleEntry<ArrayOfStringsSummary>>()
            + self
                .iter()
                .map(|entry| entry.summary().heap_size())
                .sum::<usize>()
    }

    /// Serializes this sketch into bytes in the compact ArrayOfStrings binary format.
    ///
    /// The serialized data can be read by other DataSketches implementations when summary strings
    /// are valid UTF-8 and each summary carries at most `127` strings. Empty sketches serialize
    /// with a zero seed hash.
    ///
    /// # Panics
    ///
    /// Panics if encoding a summary exceeds the `u32` byte-length limit (for example a single
    /// string longer than `u32::MAX` bytes).
    pub fn serialize(&self) -> Vec<u8> {
        serialize_compact_uncompressed(&self.compact_state)
    }

    /// Deserializes a compact ArrayOfStrings sketch using the default hash seed.
    ///
    /// The input slice must contain exactly one serialized image. Use [`Self::deserialize_frame`]
    /// to decode a single frame from a concatenated or padded buffer, or [`Self::deserialize_with`]
    /// and [`Self::deserialize_frame_with`] with [`SeededDeserializer`] to supply
    /// a custom hash seed.
    ///
    /// Also accepts data serialized by other DataSketches implementations when encoded in the
    /// compact Tuple format (`sketch_type = 1`) with the ArrayOfStrings summary serde. Summary
    /// strings are validated as UTF-8; DataSketches C++ and Go accept arbitrary bytes, and
    /// DataSketches Java replaces malformed sequences with `U+FFFD`, so use valid UTF-8 for
    /// cross-language images.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the image is
    /// truncated, malformed, violates the sketch's invariants, or contains trailing bytes. For
    /// non-empty images, the stored seed hash must match the default seed hash.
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
    pub fn deserialize_frame_with<D: FrameDeserializer<Self>>(
        bytes: &[u8],
        deserializer: D,
    ) -> Result<(Self, &[u8]), Error> {
        deserializer.deserialize_frame(bytes)
    }
}

impl Deserializer<CompactArrayOfStringsSketch> for SeededDeserializer {
    fn deserialize(self, bytes: &[u8]) -> Result<CompactArrayOfStringsSketch, Error> {
        BytesReader::decode_complete(bytes, "Tuple", |cursor| {
            deserialize_compact_tuple(cursor, self.seed())
                .map(CompactArrayOfStringsSketch::from_compact_state)
        })
    }
}

impl FrameDeserializer<CompactArrayOfStringsSketch> for SeededDeserializer {
    fn deserialize_frame(
        self,
        bytes: &[u8],
    ) -> Result<(CompactArrayOfStringsSketch, &[u8]), Error> {
        BytesReader::decode_frame(bytes, |cursor| {
            deserialize_compact_tuple(cursor, self.seed())
                .map(CompactArrayOfStringsSketch::from_compact_state)
        })
    }
}

/// Builder for [`ArrayOfStringsSketch`].
///
/// Configuration is stored without validation and checked when [`build`](Self::build) is called.
#[derive(Debug, Clone)]
pub struct ArrayOfStringsSketchBuilder {
    lg_k: u8,
    resize_factor: ResizeFactor,
    sampling_probability: f32,
    seed: u64,
}

impl Default for ArrayOfStringsSketchBuilder {
    fn default() -> Self {
        Self {
            lg_k: DEFAULT_LG_K,
            resize_factor: ResizeFactor::X8,
            sampling_probability: 1.0,
            seed: DEFAULT_UPDATE_SEED,
        }
    }
}

impl ArrayOfStringsSketchBuilder {
    /// Sets `lg_k`, the base-2 logarithm of the nominal capacity (`4..=26`).
    pub fn lg_k(self, lg_k: u8) -> Self {
        Self { lg_k, ..self }
    }

    /// Sets the hash-table resize factor.
    pub fn resize_factor(self, factor: ResizeFactor) -> Self {
        Self {
            resize_factor: factor,
            ..self
        }
    }

    /// Sets the initial uniform sampling probability in `[2^-63, 1.0]`.
    pub fn sampling_probability(self, probability: f32) -> Self {
        Self {
            sampling_probability: probability,
            ..self
        }
    }

    /// Sets the hash seed.
    pub fn seed(self, seed: u64) -> Self {
        Self { seed, ..self }
    }

    /// Builds an [`ArrayOfStringsSketch`].
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if `lg_k` is outside `4..=26`, `sampling_probability` is outside
    /// `[2^-63, 1.0]`, or the computed seed hash is zero.
    pub fn build(self) -> Result<ArrayOfStringsSketch, Error> {
        Ok(ArrayOfStringsSketch {
            table: TupleHashTable::new(
                self.lg_k,
                self.resize_factor,
                self.sampling_probability,
                self.seed,
            )?,
            is_empty: true,
        })
    }
}

/// Stateful union operator for ArrayOfStrings sketches.
///
/// Summaries of keys present in multiple inputs are kept from the first-seen input; later summaries
/// for shared keys are ignored.
///
/// # Examples
///
/// ```
/// use datasketches::aos::ArrayOfStringsSketchBuilder;
/// use datasketches::aos::ArrayOfStringsUnionBuilder;
///
/// let mut a = ArrayOfStringsSketchBuilder::default().build()?;
/// a.update("shared", ["from-a"])?;
/// let mut b = ArrayOfStringsSketchBuilder::default().build()?;
/// b.update("shared", ["from-b"])?;
///
/// let mut union = ArrayOfStringsUnionBuilder::default().build()?;
/// union.update(&a)?;
/// union.update(&b)?;
///
/// let result = union.to_sketch(true);
/// assert_eq!(
///     result.iter().next().unwrap().summary().values(),
///     &["from-a"]
/// );
/// # Ok::<(), datasketches::error::Error>(())
/// ```
#[derive(Clone)]
pub struct ArrayOfStringsUnion {
    state: UnionState<TupleEntry<ArrayOfStringsSummary>>,
}

impl fmt::Debug for ArrayOfStringsUnion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.state.fmt_debug(f, "ArrayOfStringsUnion")
    }
}

impl ArrayOfStringsUnion {
    /// Merges a mutable or compact sketch into the union.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` without modifying the union if a non-empty `sketch` has a
    /// different seed hash.
    pub fn update<'a>(
        &mut self,
        sketch: impl Into<ArrayOfStringsSketchView<'a>>,
    ) -> Result<(), Error> {
        self.state.update(sketch.into(), |_, _| {})
    }

    /// Returns the union result as a compact sketch.
    ///
    /// If `ordered` is `true`, retained entries are sorted ascending by hash.
    pub fn to_sketch(&self, ordered: bool) -> CompactArrayOfStringsSketch {
        CompactArrayOfStringsSketch::from_compact_state(self.state.to_compact_sketch_state(ordered))
    }

    /// Serializes the union result into the compact ArrayOfStrings binary format.
    ///
    /// Produces the same retained entries, theta, and seed hash as
    /// `self.to_sketch(ordered).serialize()`, and identical bytes when `ordered` is `true`.
    pub fn serialize(&self, ordered: bool) -> Vec<u8> {
        serialize_compact_uncompressed(&self.state.to_borrowed_compact_sketch_state(ordered))
    }

    /// Resets the union to its initial empty state.
    pub fn reset(&mut self) {
        self.state.reset();
    }

    /// Returns an estimate of heap memory usage in bytes.
    ///
    /// Includes the union hash-table overhead and the heap memory used by each retained summary's
    /// [`ArrayOfStringsSummary`] string storage.
    pub fn estimated_size(&self) -> usize {
        self.state.estimated_size()
            + self
                .state
                .iter_entries()
                .map(|entry| entry.summary().heap_size())
                .sum::<usize>()
    }
}

/// Builder for [`ArrayOfStringsUnion`].
#[derive(Debug, Clone)]
pub struct ArrayOfStringsUnionBuilder {
    lg_k: u8,
    resize_factor: ResizeFactor,
    sampling_probability: f32,
    seed: u64,
}

impl Default for ArrayOfStringsUnionBuilder {
    fn default() -> Self {
        Self {
            lg_k: DEFAULT_LG_K,
            resize_factor: ResizeFactor::X8,
            sampling_probability: 1.0,
            seed: DEFAULT_UPDATE_SEED,
        }
    }
}

impl ArrayOfStringsUnionBuilder {
    /// Sets `lg_k`, the base-2 logarithm of the nominal capacity (`4..=26`).
    pub fn lg_k(self, lg_k: u8) -> Self {
        Self { lg_k, ..self }
    }

    /// Sets the hash-table resize factor.
    pub fn resize_factor(self, factor: ResizeFactor) -> Self {
        Self {
            resize_factor: factor,
            ..self
        }
    }

    /// Sets the initial uniform sampling probability in `[2^-63, 1.0]`.
    pub fn sampling_probability(self, probability: f32) -> Self {
        Self {
            sampling_probability: probability,
            ..self
        }
    }

    /// Sets the hash seed.
    pub fn seed(self, seed: u64) -> Self {
        Self { seed, ..self }
    }

    /// Builds an [`ArrayOfStringsUnion`].
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if `lg_k` is outside `4..=26`, `sampling_probability` is outside
    /// `[2^-63, 1.0]`, or the computed seed hash is zero.
    pub fn build(self) -> Result<ArrayOfStringsUnion, Error> {
        Ok(ArrayOfStringsUnion {
            state: UnionState::new(
                self.lg_k,
                self.resize_factor,
                self.sampling_probability,
                self.seed,
            )?,
        })
    }
}

/// Stateful intersection operator for ArrayOfStrings sketches.
///
/// Summaries of keys present in multiple inputs are kept from the first-seen input; later summaries
/// for shared keys are ignored. A newly created operator has no result until its first successful
/// [`update`](Self::update).
///
/// # Examples
///
/// ```
/// use datasketches::aos::ArrayOfStringsIntersection;
/// use datasketches::aos::ArrayOfStringsSketchBuilder;
///
/// let mut a = ArrayOfStringsSketchBuilder::default().build()?;
/// a.update("shared", ["from-a"])?;
/// a.update("only-a", ["x"])?;
/// let mut b = ArrayOfStringsSketchBuilder::default().build()?;
/// b.update("shared", ["from-b"])?;
///
/// let mut intersection = ArrayOfStringsIntersection::default();
/// intersection.update(&a)?;
/// intersection.update(&b)?;
/// let result = intersection.to_sketch(true).unwrap();
/// assert_eq!(result.num_retained(), 1);
/// assert_eq!(
///     result.iter().next().unwrap().summary().values(),
///     &["from-a"]
/// );
/// # Ok::<(), datasketches::error::Error>(())
/// ```
#[derive(Clone)]
pub struct ArrayOfStringsIntersection {
    state: IntersectionState<TupleEntry<ArrayOfStringsSummary>>,
}

impl Default for ArrayOfStringsIntersection {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for ArrayOfStringsIntersection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.state.fmt_debug(f, "ArrayOfStringsIntersection")
    }
}

impl ArrayOfStringsIntersection {
    /// Creates an intersection operator with the default seed.
    pub fn new() -> Self {
        Self::with_seed(DEFAULT_UPDATE_SEED).unwrap()
    }

    /// Creates an intersection operator with the given `seed`.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if the computed seed hash is zero.
    pub fn with_seed(seed: u64) -> Result<Self, Error> {
        Ok(Self {
            state: IntersectionState::new(seed)?,
        })
    }

    /// Updates the intersection with a mutable or compact sketch.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` without modifying the intersection if a non-empty `sketch` has a
    /// different seed hash or appears corrupted.
    pub fn update<'a>(
        &mut self,
        sketch: impl Into<ArrayOfStringsSketchView<'a>>,
    ) -> Result<(), Error> {
        self.state.update(sketch.into(), |_, _| {})
    }

    /// Returns `true` after the first successful [`update`](Self::update).
    pub fn has_result(&self) -> bool {
        self.state.has_result()
    }

    /// Returns an estimate of heap memory usage in bytes.
    ///
    /// Includes the intersection hash-table overhead and the heap memory used by each retained
    /// summary's [`ArrayOfStringsSummary`] string storage.
    pub fn estimated_size(&self) -> usize {
        self.state.estimated_size()
            + self
                .state
                .iter_entries()
                .map(|entry| entry.summary().heap_size())
                .sum::<usize>()
    }

    /// Returns the current intersection as a compact sketch.
    ///
    /// Returns `None` until the first successful [`update`](Self::update). After that, returns
    /// `Some` even when the intersection is empty. If `ordered` is `true`, retained entries are
    /// sorted ascending by hash.
    pub fn to_sketch(&self, ordered: bool) -> Option<CompactArrayOfStringsSketch> {
        self.state
            .to_compact_sketch_state(ordered)
            .map(CompactArrayOfStringsSketch::from_compact_state)
    }
}

/// Set difference operator (`A and not B`) for ArrayOfStrings sketches.
///
/// Surviving keys keep their summaries from `A` unchanged.
///
/// # Examples
///
/// ```
/// use datasketches::aos::ArrayOfStringsANotB;
/// use datasketches::aos::ArrayOfStringsSketchBuilder;
///
/// let mut a = ArrayOfStringsSketchBuilder::default().build()?;
/// a.update("apple", ["red"])?;
/// a.update("banana", ["yellow"])?;
/// let mut b = ArrayOfStringsSketchBuilder::default().build()?;
/// b.update("banana", ["green"])?;
///
/// let diff = ArrayOfStringsANotB::default().compute(&a, &b, true)?;
/// assert_eq!(diff.num_retained(), 1);
/// assert_eq!(diff.iter().next().unwrap().summary().values(), &["red"]);
/// # Ok::<(), datasketches::error::Error>(())
/// ```
#[derive(Debug, Clone, Copy)]
pub struct ArrayOfStringsANotB {
    seed_hash: u16,
}

impl Default for ArrayOfStringsANotB {
    fn default() -> Self {
        Self::new()
    }
}

impl ArrayOfStringsANotB {
    /// Creates a set difference operator with the default seed.
    pub fn new() -> Self {
        Self::with_seed(DEFAULT_UPDATE_SEED).unwrap()
    }

    /// Creates a set difference operator for `seed`.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if the computed seed hash is zero.
    pub fn with_seed(seed: u64) -> Result<Self, Error> {
        Ok(Self {
            seed_hash: compute_seed_hash(seed, ErrorKind::InvalidArgument)?,
        })
    }

    /// Computes `a and not b`.
    ///
    /// If `ordered` is `true`, retained entries are sorted ascending by hash.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if either non-empty input has a seed hash that differs from this
    /// operator's seed.
    pub fn compute<'a, 'b>(
        &self,
        a: impl Into<ArrayOfStringsSketchView<'a>>,
        b: impl Into<ArrayOfStringsSketchView<'b>>,
        ordered: bool,
    ) -> Result<CompactArrayOfStringsSketch, Error> {
        a_not_b::compute(self.seed_hash, a.into(), b.into(), ordered)
            .map(CompactArrayOfStringsSketch::from_compact_state)
    }
}
