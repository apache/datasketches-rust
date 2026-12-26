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

//! Jaccard similarity of Theta and Tuple sketches.
//!
//! Enable `theta`, `tuple`, or both. Each input can be a mutable sketch, a compact sketch,
//! or its borrowed view. Both inputs must use the same key encoding and hash seed.
//! Tuple summaries are ignored and may have different types.
//!
//! # Examples
//!
//! ```
//! # #[cfg(all(feature = "theta", feature = "tuple"))]
//! # {
//! use datasketches::jaccard_similarity::Jaccard;
//! use datasketches::theta::ThetaSketchBuilder;
//! use datasketches::tuple::TupleSketchBuilder;
//!
//! let mut visitors = ThetaSketchBuilder::default().build()?;
//! visitors.update("Ada");
//! visitors.update("Ben");
//! let mut purchases = TupleSketchBuilder::default().build::<u64>()?;
//! purchases.update("Ada", 3);
//!
//! let result = Jaccard::default().compute(&visitors, &purchases)?;
//! assert_eq!(result.estimate(), 0.5);
//! # }
//! # Ok::<(), datasketches::error::Error>(())
//! ```

use std::fmt;
#[cfg(feature = "theta")]
use std::marker::PhantomData;

use crate::common::JaccardSimilarity;
use crate::error::Error;
use crate::error::ErrorKind;
use crate::hash::DEFAULT_UPDATE_SEED;
use crate::hash::compute_seed_hash;
#[cfg(feature = "theta")]
use crate::theta::CompactThetaSketch;
#[cfg(feature = "theta")]
use crate::theta::ThetaSketch;
#[cfg(feature = "theta")]
use crate::theta::ThetaSketchView;
use crate::thetafamily::entry;
#[cfg(feature = "tuple")]
use crate::tuple::CompactTupleSketch;
#[cfg(feature = "tuple")]
use crate::tuple::TupleSketch;
#[cfg(feature = "tuple")]
use crate::tuple::TupleSketchView;

/// A borrowed sketch for key comparisons. `S` is the Tuple summary type or `()` for Theta.
///
/// [`Jaccard`] accepts sketch references and existing sketch views directly.
pub struct SketchView<'a, S = ()>(Source<'a, S>);

enum Source<'a, S> {
    // Keep S in the type when only the theta feature is enabled.
    #[cfg(feature = "theta")]
    Theta(ThetaSketchView<'a>, PhantomData<S>),
    #[cfg(feature = "tuple")]
    Tuple(TupleSketchView<'a, S>),
}

impl<S> Copy for Source<'_, S> {}

impl<S> Clone for Source<'_, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> Copy for SketchView<'_, S> {}

impl<S> Clone for SketchView<'_, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> fmt::Debug for SketchView<'_, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            #[cfg(feature = "theta")]
            Source::Theta(view, _) => view.fmt(f),
            #[cfg(feature = "tuple")]
            Source::Tuple(view) => view.fmt(f),
        }
    }
}

#[cfg(feature = "theta")]
impl<'a> From<ThetaSketchView<'a>> for SketchView<'a> {
    fn from(view: ThetaSketchView<'a>) -> Self {
        Self(Source::Theta(view, PhantomData))
    }
}

#[cfg(feature = "theta")]
impl<'a> From<&'a ThetaSketch> for SketchView<'a> {
    fn from(sketch: &'a ThetaSketch) -> Self {
        sketch.as_view().into()
    }
}

#[cfg(feature = "theta")]
impl<'a> From<&'a CompactThetaSketch> for SketchView<'a> {
    fn from(sketch: &'a CompactThetaSketch) -> Self {
        sketch.as_view().into()
    }
}

#[cfg(feature = "tuple")]
impl<'a, S> From<TupleSketchView<'a, S>> for SketchView<'a, S> {
    fn from(view: TupleSketchView<'a, S>) -> Self {
        Self(Source::Tuple(view))
    }
}

#[cfg(feature = "tuple")]
impl<'a, S, Init, Update> From<&'a TupleSketch<S, Init, Update>> for SketchView<'a, S> {
    fn from(sketch: &'a TupleSketch<S, Init, Update>) -> Self {
        sketch.as_view().into()
    }
}

#[cfg(feature = "tuple")]
impl<'a, S> From<&'a CompactTupleSketch<S>> for SketchView<'a, S> {
    fn from(sketch: &'a CompactTupleSketch<S>) -> Self {
        sketch.as_view().into()
    }
}

// Dispatch once per input so the set operations iterate the original typed views.
macro_rules! with_view {
    ($input:expr, |$view:ident| $body:expr) => {
        match $input.into().0 {
            #[cfg(feature = "theta")]
            Source::Theta($view, _) => $body,
            #[cfg(feature = "tuple")]
            Source::Tuple($view) => $body,
        }
    };
}

/// A Jaccard similarity operator for sets of keys in Theta and Tuple sketches.
#[derive(Clone, Copy, Debug)]
pub struct Jaccard {
    seed: u64,
}

impl Default for Jaccard {
    fn default() -> Self {
        Self::with_seed(DEFAULT_UPDATE_SEED).unwrap()
    }
}

impl Jaccard {
    /// Creates an operator for sketches built with the given hash seed.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if the computed seed hash is zero.
    pub fn with_seed(seed: u64) -> Result<Self, Error> {
        compute_seed_hash(seed, ErrorKind::InvalidArgument)?;
        Ok(Self { seed })
    }

    /// Estimates the size of the key intersection divided by the size of the union,
    /// with a 95.4% confidence interval.
    ///
    /// Two empty inputs have similarity `1.0`. Exactly one empty input gives `0.0`.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if both inputs are non-empty and either seed hash
    /// differs from the operator's seed hash.
    pub fn compute<'a, 'b, S: 'a, T: 'b>(
        &self,
        a: impl Into<SketchView<'a, S>>,
        b: impl Into<SketchView<'b, T>>,
    ) -> Result<JaccardSimilarity, Error> {
        with_view!(a, |a| {
            with_view!(b, |b| entry::jaccard_similarity::compute(self.seed, a, b))
        })
    }

    /// Returns whether the inputs have the same retained hashes and theta.
    ///
    /// Two empty inputs compare equal. Exactly one empty input compares unequal.
    /// Equal sketch states need not represent identical original sets of keys.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if both inputs are non-empty and either seed hash
    /// differs from the operator's seed hash.
    pub fn exactly_equal<'a, 'b, S: 'a, T: 'b>(
        &self,
        a: impl Into<SketchView<'a, S>>,
        b: impl Into<SketchView<'b, T>>,
    ) -> Result<bool, Error> {
        with_view!(a, |a| {
            with_view!(b, |b| entry::jaccard_similarity::exactly_equal(
                self.seed, a, b
            ))
        })
    }
}
