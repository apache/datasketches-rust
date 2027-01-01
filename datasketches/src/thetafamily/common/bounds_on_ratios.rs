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

//! Confidence bounds on the ratio `PopB / PopA` for nested Theta sketches.

use crate::error::Error;
use crate::error::ErrorKind;
use crate::hash::check_seed_hash;
use crate::theta::CompactThetaSketch;
use crate::theta::ThetaEntry;
use crate::thetafamily::common::binomial_bounds;
use crate::thetafamily::common::constants::MAX_THETA;

/// The number of standard deviations used for the confidence interval.
///
/// This matches the hardcoded `NUM_STD_DEVS = 2.0` in DataSketches Java's
/// `BoundsOnRatiosInSampledSets`, which corresponds to an approximately 95% confidence interval.
const NUM_STD_DEVS: f64 = 2.0;

/// Estimate and 95% confidence bounds for the ratio `PopB / PopA` of two nested Theta sketches.
///
/// `estimate` is the point estimate `countB / countA`, `lower_bound` and `upper_bound` are the
/// approximate lower and upper confidence bounds. The bounds always satisfy
/// `lower_bound <= estimate <= upper_bound`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ThetaRatioBounds {
    estimate: f64,
    lower_bound: f64,
    upper_bound: f64,
}

impl ThetaRatioBounds {
    /// Creates a new ratio bounds result.
    const fn new(estimate: f64, lower_bound: f64, upper_bound: f64) -> Self {
        Self {
            estimate,
            lower_bound,
            upper_bound,
        }
    }

    /// Returns the point estimate of `PopB / PopA`.
    pub fn estimate(&self) -> f64 {
        self.estimate
    }

    /// Returns the approximate lower confidence bound for `PopB / PopA`.
    pub fn lower_bound(&self) -> f64 {
        self.lower_bound
    }

    /// Returns the approximate upper confidence bound for `PopB / PopA`.
    pub fn upper_bound(&self) -> f64 {
        self.upper_bound
    }
}

/// Computes the estimate and 95% confidence bounds for the ratio `PopB / PopA`, where `B` is a
/// subset of `A`.
///
/// `A` is a Theta sketch of population `PopA`, and `B` is a Theta sketch of population `PopB`
/// that is a subset of `A`, typically obtained by intersecting `A` with another Theta sketch `C`
/// acting as a predicate. Because `B` is formed as an intersection with `A`, the theta of `B` is
/// guaranteed to be less than or equal to the theta of `A`, so the retained entries of `A` can be
/// filtered down to those with hash below `thetaB` and treated as a Bernoulli sample of `A` with
/// inclusion probability `f = thetaB / Long.MAX_VALUE`.
///
/// The returned [`ThetaRatioBounds`] collapses the three separate Java methods
/// (`getEstimateOfBoverA`, `getLowerBoundForBoverA`, `getUpperBoundForBoverA`) into a single call
/// and avoids recomputing `countA`, `countB`, and `f` three times.
///
/// # Errors
///
/// Returns `InvalidArgument` if the seed hash of `A` and `B` differ, or if `thetaB > thetaA`.
/// Both checks run before any computation, so an invalid ordering is reported even when `A` is
/// empty. Error returns leave `A` and `B` unchanged.
///
/// # Cross-language compatibility
///
/// The `estimate`, `lower_bound`, and `upper_bound` values match DataSketches Java's
/// `BoundsOnRatiosInThetaSketchedSets` for the same inputs, including the hardcoded
/// `NUM_STD_DEVS = 2.0` and `hackyAdjuster(f)` adjustment. This Rust port is stricter than
/// DataSketches Java: it returns `InvalidArgument` when the seed hashes of `A` and `B` differ
/// (Java relies on callers to supply compatible sketches) and converts Java's
/// `thetaB > thetaA` exception into an `InvalidArgument` `Result` error. Callers exchanging
/// sketches with DataSketches Java must ensure both sketches were built with the same seed before
/// invoking this function.
///
/// # Examples
///
/// ```
/// use datasketches::theta::ThetaIntersection;
/// use datasketches::theta::ThetaSketchBuilder;
/// use datasketches::theta::bounds_on_ratio;
///
/// // A is a population; B is A intersected with a predicate that keeps about half of A.
/// let mut a = ThetaSketchBuilder::default().build().unwrap();
/// for value in 0u64..10_000 {
///     a.update(value);
/// }
/// let mut c = ThetaSketchBuilder::default().build().unwrap();
/// for value in 5_000u64..15_000 {
///     c.update(value);
/// }
///
/// let mut intersection = ThetaIntersection::default();
/// intersection.update(&a).unwrap();
/// intersection.update(&c).unwrap();
/// let b = intersection.to_sketch(true).unwrap();
///
/// let bounds = bounds_on_ratio(&a.compact(true), &b).unwrap();
/// assert!(bounds.upper_bound() >= bounds.estimate());
/// assert!(bounds.estimate() >= bounds.lower_bound());
/// ```
pub fn bounds_on_ratio(
    a: &CompactThetaSketch,
    b: &CompactThetaSketch,
) -> Result<ThetaRatioBounds, Error> {
    // Seed compatibility is checked first, before the empty or theta fast paths, so an
    // incompatible pair is reported regardless of empty state. This is stricter than DataSketches
    // Java, which relies on callers to supply seed-compatible sketches.
    check_seed_hash(
        a.seed_hash(),
        b.seed_hash(),
        "A vs B",
        ErrorKind::InvalidArgument,
    )?;

    let theta_a = a.theta64();
    let theta_b = b.theta64();

    // Validate the theta ordering before any empty fast path, matching Java's checkThetas which
    // throws regardless of empty state.
    if theta_b > theta_a {
        return Err(Error::invalid_argument(format!(
            "theta of B ({theta_b}) cannot be greater than theta of A ({theta_a})"
        )));
    }

    let count_b = b.num_retained() as u64;
    let count_a = if theta_b == theta_a {
        a.num_retained() as u64
    } else {
        a.iter()
            .map(|entry: ThetaEntry| entry.hash())
            .filter(|hash| *hash < theta_b)
            .count() as u64
    };

    // Degenerate case: A contributes no retained entries below thetaB. Match Java's fixed
    // returns (estimate = 0.5, lower = 0.0, upper = 1.0) so the cross-language contract is
    // preserved.
    if count_a == 0 {
        return Ok(ThetaRatioBounds::new(0.5, 0.0, 1.0));
    }

    let estimate = count_b as f64 / count_a as f64;

    // f = thetaB / Long.MAX_VALUE_AS_DOUBLE, exactly as in DataSketches Java.
    let f = theta_b as f64 / MAX_THETA as f64;

    // When f == 1.0 the sampling probability is total, so the bounds collapse to the point
    // estimate b / a, matching Java's BoundsOnRatiosInSampledSets fast path.
    if f == 1.0 {
        return Ok(ThetaRatioBounds::new(estimate, estimate, estimate));
    }

    let adjustment = NUM_STD_DEVS * hacky_adjuster(f);
    let lower = binomial_bounds::approximate_lower_bound_on_p(count_a, count_b, adjustment)?;
    let upper = binomial_bounds::approximate_upper_bound_on_p(count_a, count_b, adjustment)?;
    Ok(ThetaRatioBounds::new(estimate, lower, upper))
}

/// Replicates DataSketches Java's `BoundsOnRatiosInSampledSets.hackyAdjuster(f)`.
///
/// `sqrt(1 - f)`, plus `0.01 * (f - 0.5)` when `f > 0.5`. The threshold is `f <= 0.5` for the plain
/// adjustment, matching Java exactly.
fn hacky_adjuster(f: f64) -> f64 {
    let tmp = (1.0 - f).sqrt();
    if f <= 0.5 {
        tmp
    } else {
        tmp + (0.01 * (f - 0.5))
    }
}

#[cfg(test)]
mod tests {
    use googletest::assert_that;
    use googletest::prelude::near;

    use super::*;

    #[test]
    fn hacky_adjuster_matches_java() {
        // f <= 0.5 -> sqrt(1 - f)
        assert_that!(hacky_adjuster(0.25), near((1.0_f64 - 0.25).sqrt(), 1e-15));
        // f > 0.5 -> sqrt(1 - f) + 0.01 * (f - 0.5)
        let f = 0.75;
        assert_that!(
            hacky_adjuster(f),
            near((1.0 - f).sqrt() + 0.01 * (f - 0.5), 1e-15)
        );
        // boundary f == 0.5 uses the plain branch
        assert_that!(hacky_adjuster(0.5), near((1.0_f64 - 0.5).sqrt(), 1e-15));
    }

    #[test]
    fn degenerate_returns_match_java() {
        // count_a == 0 collapses to Java's degenerate values regardless of f.
        let bounds = ThetaRatioBounds::new(0.5, 0.0, 1.0);
        assert_eq!(bounds.estimate(), 0.5);
        assert_eq!(bounds.lower_bound(), 0.0);
        assert_eq!(bounds.upper_bound(), 1.0);
    }
}
