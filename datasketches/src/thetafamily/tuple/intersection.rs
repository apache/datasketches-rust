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

use crate::error::Error;
use crate::hash::DEFAULT_UPDATE_SEED;
use crate::thetafamily::entry::intersection::IntersectionState;
use crate::thetafamily::tuple::hash_table::TupleEntry;
use crate::thetafamily::tuple::sketch::CompactTupleSketch;
use crate::thetafamily::tuple::sketch::TupleSketchView;

/// Stateful intersection operator for Tuple sketches.
///
/// The first input supplies the initial summaries. Each later input calls
/// `combine_summaries(existing, incoming)` for shared keys, updating `existing` in place.
///
/// A newly created operator has no result. [`has_result`](Self::has_result) returns `false` and
/// [`to_sketch`](Self::to_sketch) returns `None` until the first successful
/// [`update`](Self::update).
///
/// # Examples
///
/// ```
/// # #[cfg(feature = "tuple")]
/// # {
/// use datasketches::tuple::TupleIntersection;
/// use datasketches::tuple::TupleSketchBuilder;
///
/// let mut a = TupleSketchBuilder::default().build::<u64>().unwrap();
/// a.update("shared", 3);
/// a.update("only_a", 1);
///
/// let mut b = TupleSketchBuilder::default().build::<u64>().unwrap();
/// b.update("shared", 4);
/// b.update("only_b", 1);
///
/// let mut intersection =
///     TupleIntersection::new(|existing: &mut u64, incoming| *existing += *incoming);
/// intersection.update(&a).unwrap();
/// intersection.update(&b).unwrap();
///
/// let result = intersection.to_sketch(true).unwrap();
/// assert_eq!(result.num_retained(), 1); // only "shared"
/// assert_eq!(result.iter().next().unwrap().summary(), &7); // 3 + 4
/// # }
/// ```
#[derive(Clone)]
pub struct TupleIntersection<S, Combine> {
    state: IntersectionState<TupleEntry<S>>,
    combine_summaries: Combine,
}

impl<S, Combine> fmt::Debug for TupleIntersection<S, Combine> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.state.fmt_debug(f, "TupleIntersection")
    }
}

impl<Summary, Combine> TupleIntersection<Summary, Combine>
where
    Combine: Fn(&mut Summary, &Summary),
{
    /// Creates an intersection with the default seed.
    pub fn new(combine_summaries: Combine) -> Self {
        Self::with_seed(combine_summaries, DEFAULT_UPDATE_SEED).unwrap()
    }

    /// Creates an intersection with the given `seed`.
    ///
    /// # Errors
    ///
    /// Returns an error if the computed seed hash is zero.
    pub fn with_seed(combine_summaries: Combine, seed: u64) -> Result<Self, Error> {
        Ok(Self {
            state: IntersectionState::new(seed)?,
            combine_summaries,
        })
    }

    /// Updates the intersection with a given sketch.
    ///
    /// The intersection can be viewed as starting from the "universe" set, and every update reduces
    /// the current set to the keys it shares with `sketch`. Summaries of shared keys are combined
    /// by the supplied function.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if a non-empty input has a different seed hash or a duplicate hash
    /// is encountered while building the result. An error leaves the intersection unchanged.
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

impl<S, Combine> TupleIntersection<S, Combine> {
    #[cfg(feature = "aos")]
    pub(crate) fn fmt_debug(&self, f: &mut fmt::Formatter<'_>, name: &'static str) -> fmt::Result {
        self.state.fmt_debug(f, name)
    }

    /// Returns `true` after the first successful [`update`](Self::update).
    pub fn has_result(&self) -> bool {
        self.state.has_result()
    }

    /// Returns an estimate of the intersection's memory usage in bytes.
    pub fn estimated_size(&self) -> usize {
        size_of::<Combine>() + self.state.estimated_size()
    }

    /// Iterates over the retained entries by reference.
    #[cfg(feature = "aos")]
    pub(crate) fn iter_entries(&self) -> impl Iterator<Item = &TupleEntry<S>> {
        self.state.iter_entries()
    }

    /// Returns the current intersection as a compact Tuple sketch.
    ///
    /// Returns `None` until the first successful [`update`](Self::update). After that, returns
    /// `Some` even when the intersection is empty.
    ///
    /// If `ordered` is `true`, retained entries are sorted in ascending hash order.
    pub fn to_sketch(&self, ordered: bool) -> Option<CompactTupleSketch<S>>
    where
        S: Clone,
    {
        self.state
            .to_compact_sketch_state(ordered)
            .map(CompactTupleSketch::from_compact_state)
    }
}
