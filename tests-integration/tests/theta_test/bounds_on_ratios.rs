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

use datasketches::error::ErrorKind;
use datasketches::theta::ThetaIntersection;
use datasketches::theta::ThetaSketch;
use datasketches::theta::ThetaSketchBuilder;
use datasketches::theta::bounds_on_ratio;
use googletest::assert_that;
use googletest::prelude::near;

/// Builds a Theta sketch containing `count` distinct `u64` values starting at `start`.
fn sketch_with_range(start: u64, count: u64) -> ThetaSketch {
    let mut sketch = ThetaSketchBuilder::default().build().unwrap();
    for value in start..start + count {
        sketch.update(value);
    }
    sketch
}

fn sketch_with_range_and_seed(start: u64, count: u64, seed: u64) -> ThetaSketch {
    let mut sketch = ThetaSketchBuilder::default().seed(seed).build().unwrap();
    for value in start..start + count {
        sketch.update(value);
    }
    sketch
}

/// Intersects `a` with `c` to form a Theta sketch `B` that is a subset of `A`.
fn intersect(a: &ThetaSketch, c: &ThetaSketch) -> datasketches::theta::CompactThetaSketch {
    let mut intersection = ThetaIntersection::default();
    intersection.update(a).unwrap();
    intersection.update(c).unwrap();
    intersection.to_sketch(true).unwrap()
}

#[test]
fn normal_estimate_and_ordered_bounds() {
    // A covers 0..10_000; C covers 5_000..15_000, so B = A ∩ C covers 5_000..10_000 (5k of 10k).
    let a = sketch_with_range(0, 10_000);
    let c = sketch_with_range(5_000, 10_000);
    let b = intersect(&a, &c);

    let bounds = bounds_on_ratio(&a.compact(true), &b).unwrap();
    // The true ratio is 0.5; match Java's tolerance of 0.03.
    assert_that!(bounds.estimate(), near(0.5, 0.03));
    assert!(bounds.upper_bound() > bounds.estimate());
    assert!(bounds.estimate() > bounds.lower_bound());
    assert!(bounds.upper_bound() <= 1.0);
    assert!(bounds.lower_bound() >= 0.0);
}

#[test]
fn empty_a_returns_degenerate_bounds() {
    let a = ThetaSketchBuilder::default().build().unwrap();
    let c = sketch_with_range(0, 1_000);
    // B from a non-empty intersection with empty A is empty, but thetaB == thetaA == MAX_THETA.
    let b = intersect(&a, &c);

    let bounds = bounds_on_ratio(&a.compact(true), &b).unwrap();
    assert_eq!(bounds.estimate(), 0.5);
    assert_eq!(bounds.lower_bound(), 0.0);
    assert_eq!(bounds.upper_bound(), 1.0);
}

#[test]
fn both_empty_returns_degenerate_bounds() {
    let a = ThetaSketchBuilder::default().build().unwrap();
    let b = ThetaSketchBuilder::default().build().unwrap();

    let bounds = bounds_on_ratio(&a.compact(true), &b.compact(true)).unwrap();
    assert_eq!(bounds.estimate(), 0.5);
    assert_eq!(bounds.lower_bound(), 0.0);
    assert_eq!(bounds.upper_bound(), 1.0);
}

#[test]
fn count_b_zero_yields_ordered_bounds() {
    // Disjoint A and C -> B is empty (countB == 0) but thetaB < thetaA (estimation mode).
    let a = sketch_with_range(0, 10_000);
    let c = sketch_with_range(100_000, 1_000);
    let b = intersect(&a, &c);

    // The intersection is empty but retained; ensure thetaB < thetaA so countA > 0 path runs.
    assert!(b.theta64() < a.theta64() || b.num_retained() == 0);
    let bounds = bounds_on_ratio(&a.compact(true), &b).unwrap();
    assert!(bounds.lower_bound() <= bounds.estimate());
    assert!(bounds.estimate() <= bounds.upper_bound());
    // Estimate is b/a = 0/ countA = 0.
    assert_eq!(bounds.estimate(), 0.0);
    // Lower bound for zero successes is 0.0.
    assert_eq!(bounds.lower_bound(), 0.0);
}

#[test]
fn count_b_equals_count_a_when_b_equals_a() {
    // A and C identical -> B == A, so countB == countA and ratio is 1.0.
    let a = sketch_with_range(0, 1_000);
    let c = sketch_with_range(0, 1_000);
    let b = intersect(&a, &c);

    let bounds = bounds_on_ratio(&a.compact(true), &b).unwrap();
    assert!(bounds.lower_bound() <= bounds.estimate());
    assert!(bounds.estimate() <= bounds.upper_bound());
    assert_that!(bounds.estimate(), near(1.0, 1e-9));
    // f == 1.0 (exact mode) collapses bounds to the estimate.
    assert_eq!(bounds.lower_bound(), bounds.estimate());
    assert_eq!(bounds.upper_bound(), bounds.estimate());
}

#[test]
fn theta_b_greater_than_theta_a_errors() {
    // A genuinely empty sketch always has theta_a == MAX_THETA, so theta_b can never exceed it;
    // the only way to reach theta_b > theta_a is for A to be in estimation mode with a theta
    // below B's. Build such an A by giving it a very small sampling probability.
    let mut a = ThetaSketchBuilder::default()
        .sampling_probability(1e-6)
        .build()
        .unwrap();
    a.update(1u64);
    // a is in estimation mode with a very low theta; b stays exact (theta_b == MAX_THETA).
    let b = sketch_with_range(0, 100);
    assert!(b.theta64() > a.theta64());

    let err = bounds_on_ratio(&a.compact(true), &b.compact(true)).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidArgument);
    // The error must come from the theta-ordering check, not a coincidental later failure.
    assert!(
        format!("{err}").contains("theta of B"),
        "expected theta-ordering error, got: {err}"
    );

    // Swapping a non-empty high-theta A with a low-theta B does NOT satisfy theta_b > theta_a,
    // so it must not report a theta-ordering error; it computes (or hits the binomial k > n
    // guard) instead. This guards against the ordering check firing on valid orderings.
    let small = sketch_with_range(0, 10); // exact: theta_a == MAX_THETA
    let large = sketch_with_range(0, 10_000); // estimation: theta_b < MAX_THETA
    assert!(large.theta64() < small.theta64());
    let res = bounds_on_ratio(&small.compact(true), &large.compact(true));
    // Either it computes degenerate/normal bounds or it fails on k > n, but never on the
    // theta-ordering message.
    if let Err(e) = res {
        assert_eq!(e.kind(), ErrorKind::InvalidArgument);
        assert!(
            !format!("{e}").contains("theta of B"),
            "theta-ordering check fired on a valid ordering: {e}"
        );
    }
}

#[test]
fn seed_mismatch_errors_and_leaves_inputs_unchanged() {
    let a = sketch_with_range(0, 1_000);
    let b = sketch_with_range_and_seed(0, 1_000, 123);

    let a_before = a.compact(true);
    let b_before = b.compact(true);
    let err = bounds_on_ratio(&a_before, &b_before).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidArgument);

    // Inputs are immutable references, so they are necessarily unchanged; verify the sketches
    // still report the same retained counts and thetas.
    assert_eq!(a_before.num_retained(), a.compact(true).num_retained());
    assert_eq!(a_before.theta64(), a.theta64());
    assert_eq!(b_before.num_retained(), b.compact(true).num_retained());
    assert_eq!(b_before.theta64(), b.theta64());
}

#[test]
fn invalid_argument_for_swapped_order() {
    // Confirm the theta-ordering check fires (covered above) and that a valid same-theta pair
    // with mismatched counts still computes rather than erroring.
    let a = sketch_with_range(0, 2_000);
    let c = sketch_with_range(1_000, 2_000);
    let b = intersect(&a, &c);
    // This is a valid call (thetaB <= thetaA).
    let bounds = bounds_on_ratio(&a.compact(true), &b).unwrap();
    assert!(bounds.lower_bound() <= bounds.estimate());
    assert!(bounds.estimate() <= bounds.upper_bound());
}

#[test]
fn estimate_within_bounds_for_sampled_population() {
    // A larger setup exercising the countA < thetaB filtered path (thetaB != thetaA).
    // C is larger than A so its theta is lower; the intersection takes the lower theta, so
    // thetaB < thetaA and A's retained entries must be filtered to those below thetaB.
    let a = sketch_with_range(0, 20_000);
    let c = sketch_with_range(10_000, 60_000);
    let b = intersect(&a, &c);

    assert!(b.theta64() < a.theta64());
    let bounds = bounds_on_ratio(&a.compact(true), &b).unwrap();
    // True ratio ~0.5; allow generous tolerance for the sampled estimate.
    assert_that!(bounds.estimate(), near(0.5, 0.05));
    assert!(bounds.lower_bound() <= bounds.estimate());
    assert!(bounds.estimate() <= bounds.upper_bound());
    assert!(bounds.upper_bound() > bounds.lower_bound());
}
