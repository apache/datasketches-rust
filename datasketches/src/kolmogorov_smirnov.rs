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

//! Two-sample Kolmogorov–Smirnov comparisons of sketched distributions.
//!
//! Pass references to any two KLL or Classic Quantiles sketches with the same item type.
//! The sketches may have different values of `k`. Enable `kll`, `quantiles`, or both.
//!
//! # Examples
//!
//! ```
//! # #[cfg(all(feature = "kll", feature = "quantiles"))]
//! # {
//! use datasketches::kll::KllSketch;
//! use datasketches::kolmogorov_smirnov as ks;
//! use datasketches::quantiles::QuantilesSketch;
//!
//! let mut baseline = KllSketch::default();
//! let mut current = QuantilesSketch::default();
//! for i in 0..25 {
//!     baseline.update(i);
//!     current.update(i + 10);
//! }
//! assert_eq!(ks::distance(&baseline, &current), Some(0.4));
//! assert!(!ks::test(&baseline, &current, 0.05)?);
//! assert!(ks::test(&baseline, &current, 0.10)?);
//! # }
//! # Ok::<(), datasketches::error::Error>(())
//! ```
#![doc(alias = "KS")]

use std::fmt;

use crate::common::quantile::SortedViewEntry;
use crate::error::Error;
#[cfg(feature = "kll")]
use crate::kll::KllSketch;
#[cfg(feature = "quantiles")]
use crate::quantiles::QuantilesSketch;

/// A borrowed KLL or Classic Quantiles sketch for distribution comparisons.
///
/// [`distance()`], [`threshold()`], and [`test()`] accept sketch references directly.
pub struct QuantileSketchView<'a, T>(Source<'a, T>);

enum Source<'a, T> {
    #[cfg(feature = "kll")]
    Kll(&'a KllSketch<T>),
    #[cfg(feature = "quantiles")]
    Quantiles(&'a QuantilesSketch<T>),
}

impl<T> Copy for Source<'_, T> {}

impl<T> Clone for Source<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for QuantileSketchView<'_, T> {}

impl<T> Clone for QuantileSketchView<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

#[cfg(feature = "kll")]
impl<'a, T> From<&'a KllSketch<T>> for QuantileSketchView<'a, T> {
    fn from(sketch: &'a KllSketch<T>) -> Self {
        Self(Source::Kll(sketch))
    }
}

#[cfg(feature = "quantiles")]
impl<'a, T> From<&'a QuantilesSketch<T>> for QuantileSketchView<'a, T> {
    fn from(sketch: &'a QuantilesSketch<T>) -> Self {
        Self(Source::Quantiles(sketch))
    }
}

impl<T: Clone + Ord> fmt::Debug for QuantileSketchView<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QuantileSketchView")
            .field("total_weight", &self.total_weight())
            .finish_non_exhaustive()
    }
}

impl<T: Clone + Ord> QuantileSketchView<'_, T> {
    fn total_weight(&self) -> u64 {
        match self.0 {
            #[cfg(feature = "kll")]
            Source::Kll(s) => s.total_weight(),
            #[cfg(feature = "quantiles")]
            Source::Quantiles(s) => s.total_weight(),
        }
    }

    fn sorted_entries(&self) -> Vec<SortedViewEntry<T>> {
        match self.0 {
            #[cfg(feature = "kll")]
            Source::Kll(s) => s.sorted_view().into_entries(),
            #[cfg(feature = "quantiles")]
            Source::Quantiles(s) => s.sorted_view().into_entries(),
        }
    }

    fn threshold_inputs(&self) -> (usize, f64) {
        match self.0 {
            #[cfg(feature = "kll")]
            Source::Kll(s) => (s.num_retained(), s.normalized_rank_error()),
            #[cfg(feature = "quantiles")]
            Source::Quantiles(s) => (s.num_retained(), s.normalized_rank_error()),
        }
    }
}

/// Returns the largest absolute difference between the two estimated cumulative distributions.
///
/// The distance is in `[0, 1]`. Returns `None` if either sketch is empty.
/// Ties are counted in full on both sides before comparing ranks.
#[doc(alias("delta", "KS delta", "ks_delta", "computeKSDelta"))]
#[doc(alias("KS distance", "ks_distance"))]
pub fn distance<'a, 'b, T: Clone + Ord + 'a + 'b>(
    left: impl Into<QuantileSketchView<'a, T>>,
    right: impl Into<QuantileSketchView<'b, T>>,
) -> Option<f64> {
    let left = left.into();
    let right = right.into();
    let left_weight = left.total_weight();
    let right_weight = right.total_weight();
    if left_weight == 0 || right_weight == 0 {
        return None;
    }

    let left_entries = left.sorted_entries();
    let right_entries = right.sorted_entries();
    let mut left = left_entries.iter().peekable();
    let mut right = right_entries.iter().peekable();
    let mut left_cumulative = 0;
    let mut right_cumulative = 0;
    let mut max_difference = 0;
    // Once one CDF reaches one, the other can only close the gap.
    while let (Some(&l), Some(&r)) = (left.peek(), right.peek()) {
        let value = (&l.item).min(&r.item);
        while let Some(entry) = left.next_if(|entry| &entry.item == value) {
            left_cumulative = entry.cumulative_weight;
        }
        while let Some(entry) = right.next_if(|entry| &entry.item == value) {
            right_cumulative = entry.cumulative_weight;
        }
        // Nearly equal ranks can round to the same f64. Subtract before dividing.
        let l = u128::from(left_cumulative) * u128::from(right_weight);
        let r = u128::from(right_cumulative) * u128::from(left_weight);
        max_difference = max_difference.max(l.abs_diff(r));
    }
    Some(max_difference as f64 / (u128::from(left_weight) * u128::from(right_weight)) as f64)
}

/// Returns the approximate rejection threshold for a two-sided test.
///
/// The calculation uses the retained item counts as sample sizes and adds both sketches'
/// empirical normalized rank errors. Compaction, merging, and weighted updates can change
/// the retained counts even for the same distribution and total weight. The rank error
/// estimates are independent of the chosen `significance_level`. This heuristic provides
/// no guarantee on the false positive rate and does not compute a p-value.
/// The threshold can reach or exceed `1.0`, in which case [`test()`] cannot reject.
///
/// Returns `Ok(None)` if either sketch is empty.
///
/// # Errors
///
/// Returns `InvalidArgument` unless `0 < significance_level < 1`, even for empty sketches.
#[doc(alias("KS threshold", "ks_threshold", "computeKSThreshold"))]
pub fn threshold<'a, 'b, T: Clone + Ord + 'a + 'b>(
    left: impl Into<QuantileSketchView<'a, T>>,
    right: impl Into<QuantileSketchView<'b, T>>,
    significance_level: f64,
) -> Result<Option<f64>, Error> {
    if !(significance_level > 0.0 && significance_level < 1.0) {
        return Err(Error::invalid_argument(format!(
            "significance_level must be in (0, 1), got {significance_level}"
        )));
    }
    let (n, left_error) = left.into().threshold_inputs();
    let (m, right_error) = right.into().threshold_inputs();
    if n == 0 || m == 0 {
        return Ok(None);
    }
    // Avoid underflow in ln(alpha / 2) for subnormal significance levels.
    let factor = -0.5 * (significance_level.ln() - std::f64::consts::LN_2);
    let critical = (factor * (1.0 / n as f64 + 1.0 / m as f64)).sqrt();
    Ok(Some(critical + (left_error + right_error)))
}

/// Returns whether the [`distance()`] strictly exceeds the approximate [`threshold()`].
///
/// Returns `Ok(false)` if either sketch is empty. Failure to reject does not establish
/// that the underlying distributions are identical.
///
/// # Errors
///
/// Returns `InvalidArgument` unless `0 < significance_level < 1`, even for empty sketches.
#[doc(alias("KS test", "ks_test", "kolmogorovSmirnovTest"))]
pub fn test<'a, 'b, T: Clone + Ord + 'a + 'b>(
    left: impl Into<QuantileSketchView<'a, T>>,
    right: impl Into<QuantileSketchView<'b, T>>,
    significance_level: f64,
) -> Result<bool, Error> {
    let left = left.into();
    let right = right.into();
    let Some(limit) = threshold(left, right, significance_level)? else {
        return Ok(false);
    };
    Ok(limit < 1.0 && distance(left, right).is_some_and(|d| d > limit))
}
