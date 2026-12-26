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
use std::ops::AddAssign;

use crate::codec::Value;
use crate::common::ResizeFactor;
use crate::error::Error;
use crate::hash::DEFAULT_UPDATE_SEED;
use crate::thetafamily::common::constants::DEFAULT_LG_K;
use crate::thetafamily::entry::union::UnionState;
use crate::thetafamily::tuple::hash_table::TupleEntry;
use crate::thetafamily::tuple::serialization::serialize_compact_uncompressed;
use crate::thetafamily::tuple::sketch::CompactTupleSketch;
use crate::thetafamily::tuple::sketch::TupleSketchView;

/// Union (set OR) of Tuple sketches.
///
/// For shared keys, [`TupleUnionBuilder::build`] adds the incoming summary to the existing one.
/// [`TupleUnionBuilder::build_with`] fixes a custom combiner for the lifetime of the union,
/// including after [`reset`](Self::reset).
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "tuple")]
/// # {
/// use datasketches::tuple::TupleSketchBuilder;
/// use datasketches::tuple::TupleUnionBuilder;
///
/// let mut a = TupleSketchBuilder::default().build::<u64>().unwrap();
/// a.update("apple", 1);
/// a.update("banana", 1);
///
/// let mut b = TupleSketchBuilder::default().build::<u64>().unwrap();
/// b.update("banana", 1);
/// b.update("cherry", 1);
///
/// let mut union = TupleUnionBuilder::default().build::<u64>().unwrap();
/// union.update(&a).unwrap();
/// union.update(&b).unwrap();
///
/// let result = union.to_sketch(true);
/// assert_eq!(result.num_retained(), 3); // apple, banana, cherry
/// # }
/// ```
#[derive(Clone)]
pub struct TupleUnion<S, Combine = ()> {
    state: UnionState<TupleEntry<S>>,
    combine_summaries: Combine,
}

impl<S, Combine> fmt::Debug for TupleUnion<S, Combine> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.state.fmt_debug(f, "TupleUnion")
    }
}

impl<S: for<'a> AddAssign<&'a S>> TupleUnion<S> {
    /// Merges a mutable or compact sketch, adding the incoming summary for each shared key.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if a non-empty input has a different seed hash.
    pub fn update<'a>(&mut self, sketch: impl Into<TupleSketchView<'a, S>>) -> Result<(), Error>
    where
        S: Clone + 'a,
    {
        self.state.update(sketch.into(), |existing, incoming| {
            *existing.summary_mut() += incoming.summary();
        })
    }
}

impl<Summary, Combine> TupleUnion<Summary, Combine>
where
    Combine: Fn(&mut Summary, &Summary),
{
    /// Merges a mutable or compact sketch, calling the combiner supplied to
    /// [`TupleUnionBuilder::build_with`] for each shared key.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if a non-empty input has a different seed hash.
    pub fn update<'a>(
        &mut self,
        sketch: impl Into<TupleSketchView<'a, Summary>>,
    ) -> Result<(), Error>
    where
        Summary: Clone + 'a,
    {
        self.state.update(sketch.into(), |existing, incoming| {
            (self.combine_summaries)(existing.summary_mut(), incoming.summary());
        })
    }
}

impl<S, Combine> TupleUnion<S, Combine> {
    #[cfg(feature = "aos")]
    pub(crate) fn fmt_debug(&self, f: &mut fmt::Formatter<'_>, name: &'static str) -> fmt::Result {
        self.state.fmt_debug(f, name)
    }

    /// Returns the union as a [`CompactTupleSketch`].
    ///
    /// If `ordered` is `true`, retained entries are sorted ascending by hash.
    pub fn to_sketch(&self, ordered: bool) -> CompactTupleSketch<S>
    where
        S: Clone,
    {
        CompactTupleSketch::from_compact_state(self.state.to_compact_sketch_state(ordered))
    }

    /// Serializes the union result into the compact Tuple binary format.
    ///
    /// The result is the same as `self.to_sketch(ordered).serialize()`: the same retained entries,
    /// theta, and seed hash, and identical bytes when `ordered` is `true`. Unordered results may
    /// list the retained entries in a different order. Summaries are encoded in place instead of
    /// being cloned into an intermediate sketch, so `S` does not need to implement [`Clone`].
    ///
    /// The serialized data can be read by other DataSketches implementations when both sides use
    /// the same [`Value`] summary encoding.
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
    /// use datasketches::tuple::CompactTupleSketch;
    /// use datasketches::tuple::TupleSketchBuilder;
    /// use datasketches::tuple::TupleUnionBuilder;
    ///
    /// let mut sketch = TupleSketchBuilder::default().build::<u64>().unwrap();
    /// sketch.update("apple", 1);
    ///
    /// let mut union = TupleUnionBuilder::default().build::<u64>().unwrap();
    /// union.update(&sketch).unwrap();
    ///
    /// let bytes = union.serialize(true);
    /// let result = CompactTupleSketch::<u64>::deserialize(&bytes).unwrap();
    /// assert_eq!(result.num_retained(), 1);
    /// # }
    /// ```
    pub fn serialize(&self, ordered: bool) -> Vec<u8>
    where
        S: Value,
    {
        serialize_compact_uncompressed(&self.state.to_borrowed_compact_sketch_state(ordered))
    }

    /// Resets the union to its initial empty state.
    pub fn reset(&mut self) {
        self.state.reset();
    }

    /// Returns an estimate of the union's memory usage in bytes.
    pub fn estimated_size(&self) -> usize {
        size_of::<Combine>() + self.state.estimated_size()
    }

    /// Iterates over the retained entries by reference.
    #[cfg(feature = "aos")]
    pub(crate) fn iter_entries(&self) -> impl Iterator<Item = &TupleEntry<S>> {
        self.state.iter_entries()
    }
}

/// Builder for [`TupleUnion`].
///
/// Configuration is checked when [`build`](Self::build) or [`build_with`](Self::build_with) is
/// called.
#[derive(Debug, Clone)]
pub struct TupleUnionBuilder {
    lg_k: u8,
    resize_factor: ResizeFactor,
    sampling_probability: f32,
    seed: u64,
}

impl Default for TupleUnionBuilder {
    fn default() -> Self {
        Self {
            lg_k: DEFAULT_LG_K,
            resize_factor: ResizeFactor::X8,
            sampling_probability: 1.0,
            seed: DEFAULT_UPDATE_SEED,
        }
    }
}

impl TupleUnionBuilder {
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

    /// Builds an additive union. Each shared key accumulates summaries with `existing += incoming`.
    ///
    /// # Errors
    ///
    /// Returns an error if `lg_k` is outside `[4, 26]`, `sampling_probability` is outside
    /// `[2^-63, 1.0]`, or the computed seed hash is zero.
    pub fn build<S: for<'a> AddAssign<&'a S>>(self) -> Result<TupleUnion<S>, Error> {
        self.build_inner(())
    }

    /// Builds a union that calls `combine_summaries(existing, incoming)` for each shared key. The
    /// first occurrence supplies the initial summary. Later occurrences update it in place.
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
    /// use datasketches::tuple::TupleUnionBuilder;
    ///
    /// let union = TupleUnionBuilder::default()
    ///     .lg_k(12)
    ///     .build_with(|existing: &mut u64, incoming| *existing = (*existing).max(*incoming))
    ///     .unwrap();
    /// # }
    /// ```
    pub fn build_with<Summary, Combine>(
        self,
        combine_summaries: Combine,
    ) -> Result<TupleUnion<Summary, Combine>, Error>
    where
        Combine: Fn(&mut Summary, &Summary),
    {
        self.build_inner(combine_summaries)
    }

    fn build_inner<S, Combine>(
        self,
        combine_summaries: Combine,
    ) -> Result<TupleUnion<S, Combine>, Error> {
        Ok(TupleUnion {
            state: UnionState::new(
                self.lg_k,
                self.resize_factor,
                self.sampling_probability,
                self.seed,
            )?,
            combine_summaries,
        })
    }
}
