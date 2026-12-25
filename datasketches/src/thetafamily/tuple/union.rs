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

use crate::codec::Value;
use crate::common::ResizeFactor;
use crate::error::Error;
use crate::hash::DEFAULT_UPDATE_SEED;
use crate::thetafamily::common::constants::DEFAULT_LG_K;
use crate::thetafamily::entry::union::UnionState;
use crate::tuple::hash_table::TupleEntry;
use crate::tuple::serialization::serialize_compact_uncompressed;
use crate::tuple::sketch::CompactTupleSketch;
use crate::tuple::sketch::TupleSketchView;

/// Union (set OR) of Tuple sketches.
///
/// For each shared key, `combiner(existing, incoming)` updates the existing summary in place
/// using the summary from the incoming sketch.
///
/// # Examples
///
/// ```
/// use datasketches::tuple::DefaultUpdatePolicy;
/// use datasketches::tuple::TupleSketchBuilder;
/// use datasketches::tuple::TupleUnionBuilder;
///
/// let update_policy = DefaultUpdatePolicy::<u64>::default();
/// let mut a = TupleSketchBuilder::new(update_policy).build().unwrap();
/// a.update("apple", 1);
/// a.update("banana", 1);
///
/// let mut b = TupleSketchBuilder::new(update_policy).build().unwrap();
/// b.update("banana", 1);
/// b.update("cherry", 1);
///
/// let mut union = TupleUnionBuilder::new(|a: &mut u64, b| *a += *b)
///     .build()
///     .unwrap();
/// union.update(&a).unwrap();
/// union.update(&b).unwrap();
///
/// let result = union.to_sketch(true);
/// assert_eq!(result.num_retained(), 3); // apple, banana, cherry
/// ```
#[derive(Clone)]
pub struct TupleUnion<S, C> {
    state: UnionState<TupleEntry<S>>,
    combiner: C,
}

impl<S, C> fmt::Debug for TupleUnion<S, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.state.fmt_debug(f, "TupleUnion")
    }
}

impl<S, C: Fn(&mut S, &S)> TupleUnion<S, C> {
    /// Merges a sketch into the union.
    ///
    /// Accepts either a [`TupleSketch`](crate::tuple::TupleSketch) or a
    /// [`CompactTupleSketch`] through [`TupleSketchView`]. Keys present in both the running union
    /// and `sketch` have their summaries combined by the supplied function.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if a non-empty `sketch` has a different seed hash from this
    /// union.
    pub fn update<'a>(&mut self, sketch: impl Into<TupleSketchView<'a, S>>) -> Result<(), Error>
    where
        S: Clone + 'a,
    {
        self.state.update(sketch.into(), |existing, incoming| {
            (self.combiner)(existing.summary_mut(), incoming.summary());
        })
    }
}

impl<S, C> TupleUnion<S, C> {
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
    /// list the retained entries in a different order. Summaries are encoded in
    /// place instead of being cloned into an intermediate sketch, so `S` does not need to
    /// implement [`Clone`].
    ///
    /// The serialized data can be read by other DataSketches implementations when both sides
    /// use the same [`Value`] summary encoding.
    ///
    /// # Panics
    ///
    /// Panics if encoding a summary exceeds a length limit of its [`Value`] implementation
    /// (for example, a `String` longer than `u32::MAX` bytes).
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::tuple::CompactTupleSketch;
    /// use datasketches::tuple::DefaultUpdatePolicy;
    /// use datasketches::tuple::TupleSketchBuilder;
    /// use datasketches::tuple::TupleUnionBuilder;
    ///
    /// let mut sketch = TupleSketchBuilder::new(DefaultUpdatePolicy::<u64>::default())
    ///     .build()
    ///     .unwrap();
    /// sketch.update("apple", 1);
    ///
    /// let mut union = TupleUnionBuilder::new(|a: &mut u64, b| *a += *b)
    ///     .build()
    ///     .unwrap();
    /// union.update(&sketch).unwrap();
    ///
    /// let bytes = union.serialize(true);
    /// let result = CompactTupleSketch::<u64>::deserialize(&bytes).unwrap();
    /// assert_eq!(result.num_retained(), 1);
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
        size_of::<C>() + self.state.estimated_size()
    }
}

/// Builder for [`TupleUnion`].
///
/// Configuration is stored without validation and checked when [`build()`](Self::build) is called.
#[derive(Clone)]
pub struct TupleUnionBuilder<C> {
    lg_k: u8,
    resize_factor: ResizeFactor,
    sampling_probability: f32,
    seed: u64,
    combiner: C,
}

impl<C> fmt::Debug for TupleUnionBuilder<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TupleUnionBuilder")
            .field("lg_k", &self.lg_k)
            .field("resize_factor", &self.resize_factor)
            .field("sampling_probability", &self.sampling_probability)
            .field("seed", &self.seed)
            .finish_non_exhaustive()
    }
}

impl<C> TupleUnionBuilder<C> {
    /// Creates a builder with a function that combines the incoming summary into the existing
    /// summary for each shared key.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::tuple::TupleUnionBuilder;
    ///
    /// let union = TupleUnionBuilder::new(|a: &mut u64, b| *a += *b)
    ///     .lg_k(12)
    ///     .build()
    ///     .unwrap();
    /// ```
    pub fn new<S>(combiner: C) -> Self
    where
        C: Fn(&mut S, &S),
    {
        Self {
            lg_k: DEFAULT_LG_K,
            resize_factor: ResizeFactor::X8,
            sampling_probability: 1.0,
            seed: DEFAULT_UPDATE_SEED,
            combiner,
        }
    }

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

    /// Builds the [`TupleUnion`].
    ///
    /// # Errors
    ///
    /// Returns an error if `lg_k` is outside `[4, 26]`, `sampling_probability` is outside
    /// `[2^-63, 1.0]`, or the computed seed hash is zero.
    pub fn build<S>(self) -> Result<TupleUnion<S, C>, Error>
    where
        C: Fn(&mut S, &S),
    {
        Ok(TupleUnion {
            state: UnionState::new(
                self.lg_k,
                self.resize_factor,
                self.sampling_probability,
                self.seed,
            )?,
            combiner: self.combiner,
        })
    }
}
