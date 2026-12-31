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

use datasketches::common::JaccardSimilarity;
use datasketches::error::ErrorKind;
use datasketches::theta::ThetaSketch;
use datasketches::theta::ThetaSketchBuilder;
use datasketches::theta::ThetaSketchView;
use datasketches::tuple::TupleJaccardSimilarity;
use datasketches::tuple::TupleSketch;
use datasketches::tuple::TupleSketchBuilder;
use datasketches::tuple::TupleSketchView;
use googletest::assert_that;
use googletest::prelude::near;
use tests_integration::ZERO_HASH_SEED;

use crate::tuple_sketch_with_range;

fn assert_jaccard_exact(actual: JaccardSimilarity, expected: f64) {
    assert_eq!(actual.lower_bound(), expected);
    assert_eq!(actual.estimate(), expected);
    assert_eq!(actual.upper_bound(), expected);
}

fn assert_close(actual: f64, expected: f64, margin: f64) {
    assert_that!(actual, near(expected, margin));
}

fn assert_jaccard_estimate(actual: JaccardSimilarity, expected: f64) {
    assert_close(actual.lower_bound(), expected, 0.01);
    assert_close(actual.estimate(), expected, 0.01);
    assert_close(actual.upper_bound(), expected, 0.01);
}

fn non_empty_sketch_without_retained_entries(
    sampling_probability: f32,
    value: &str,
) -> TupleSketch<u64> {
    let mut sketch = TupleSketchBuilder::default()
        .sampling_probability(sampling_probability)
        .build::<u64>()
        .unwrap();
    sketch.update(value, 1u64);

    assert!(!sketch.is_empty());
    assert_eq!(sketch.num_retained(), 0);
    sketch
}

fn theta_sketch_with_range(start: u64, count: u64) -> ThetaSketch {
    let mut sketch = ThetaSketchBuilder::default().build().unwrap();
    for i in 0..count {
        sketch.update(start + i);
    }
    sketch
}

fn non_empty_theta_sketch_without_retained_entries(
    sampling_probability: f32,
    value: &str,
) -> ThetaSketch {
    let mut sketch = ThetaSketchBuilder::default()
        .sampling_probability(sampling_probability)
        .build()
        .unwrap();
    sketch.update(value);

    assert!(!sketch.is_empty());
    assert_eq!(sketch.num_retained(), 0);
    sketch
}

#[test]
fn test_empty() {
    let sketch_a = TupleSketchBuilder::default().build::<u64>().unwrap();
    let sketch_b = TupleSketchBuilder::default().build::<u64>().unwrap();

    let operator = TupleJaccardSimilarity::default();
    let jaccard = operator.compute(&sketch_a, &sketch_b).unwrap();

    assert_jaccard_exact(jaccard, 1.0);
    assert!(operator.exactly_equal(&sketch_a, &sketch_b).unwrap());
}

#[test]
fn test_summary_values_and_types_do_not_affect_similarity() {
    let mut sketch_a = TupleSketchBuilder::default().build::<u64>().unwrap();
    let mut sketch_b = TupleSketchBuilder::default().build::<i64>().unwrap();
    for key in 0..1000 {
        sketch_a.update(key, 1u64);
        sketch_b.update(key, -7i64);
    }

    let operator = TupleJaccardSimilarity::default();
    let jaccard = operator.compute(&sketch_a, &sketch_b).unwrap();
    assert_jaccard_exact(jaccard, 1.0);
    assert!(operator.exactly_equal(&sketch_a, &sketch_b).unwrap());

    let compact_a = sketch_a.compact(true);
    let compact_b = sketch_b.compact(true);
    let jaccard = operator.compute(&compact_a, &compact_b).unwrap();
    assert_jaccard_exact(jaccard, 1.0);
    assert!(operator.exactly_equal(&sketch_a, &compact_b).unwrap());
    assert!(operator.exactly_equal(&compact_a, &sketch_b).unwrap());
}

#[test]
fn test_half_overlap_estimation_mode() {
    let sketch_a = tuple_sketch_with_range(0, 10000);
    let sketch_b = tuple_sketch_with_range(5000, 10000);

    let operator = TupleJaccardSimilarity::default();
    let jaccard = operator.compute(&sketch_a, &sketch_b).unwrap();
    assert_jaccard_estimate(jaccard, 0.33);
    assert!(!operator.exactly_equal(&sketch_a, &sketch_b).unwrap());

    let jaccard = operator
        .compute(&sketch_a.compact(true), &sketch_b.compact(true))
        .unwrap();
    assert_jaccard_estimate(jaccard, 0.33);
}

#[test]
fn test_custom_seed_and_seed_mismatch() {
    let seed = 123;
    let empty = TupleSketchBuilder::default().build::<u64>().unwrap();
    let mut sketch_a = TupleSketchBuilder::default()
        .seed(seed)
        .build::<u64>()
        .unwrap();
    let mut sketch_b = TupleSketchBuilder::default()
        .seed(seed)
        .build::<u64>()
        .unwrap();
    for value in 0..1000 {
        sketch_a.update(value, 1u64);
        sketch_b.update(value, 2u64);
    }

    let operator = TupleJaccardSimilarity::with_seed(seed).unwrap();
    let jaccard = operator.compute(&sketch_a, &sketch_b).unwrap();
    assert_jaccard_exact(jaccard, 1.0);
    assert!(operator.exactly_equal(&sketch_a, &sketch_b).unwrap());
    assert_eq!(
        TupleJaccardSimilarity::with_seed(ZERO_HASH_SEED)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
    let default_operator = TupleJaccardSimilarity::default();
    assert_eq!(
        default_operator
            .compute(&sketch_a, &sketch_b)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        default_operator
            .exactly_equal(&sketch_a, &sketch_b)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
    assert_jaccard_exact(default_operator.compute(&empty, &sketch_a).unwrap(), 0.0);
    assert!(!default_operator.exactly_equal(&empty, &sketch_a).unwrap());
}

#[test]
fn test_equal_theta_non_empty_sketches_with_no_retained_entries_are_identical() {
    let sketch_a = non_empty_sketch_without_retained_entries(1e-12, "apple");
    let sketch_b = non_empty_sketch_without_retained_entries(1e-12, "banana");

    assert_eq!(sketch_a.theta64(), sketch_b.theta64());

    let operator = TupleJaccardSimilarity::default();
    assert_jaccard_exact(operator.compute(&sketch_a, &sketch_b).unwrap(), 1.0);
    assert_jaccard_exact(operator.compute(&sketch_a, &sketch_a).unwrap(), 1.0);
    assert!(operator.exactly_equal(&sketch_a, &sketch_b).unwrap());
}

#[test]
fn test_distinct_theta_non_empty_sketches_with_no_retained_entries_are_uncertain() {
    let sketch_a = non_empty_sketch_without_retained_entries(1e-12, "apple");
    let different_theta = non_empty_sketch_without_retained_entries(2e-12, "orange");

    assert_ne!(sketch_a.theta64(), different_theta.theta64());

    let operator = TupleJaccardSimilarity::default();
    let jaccard = operator.compute(&sketch_a, &different_theta).unwrap();
    assert_eq!(jaccard.lower_bound(), 0.0);
    assert_eq!(jaccard.estimate(), 0.5);
    assert_eq!(jaccard.upper_bound(), 1.0);

    assert!(!operator.exactly_equal(&sketch_a, &different_theta).unwrap());
}

#[test]
fn test_with_theta_exact_mode() {
    let tuple_a = tuple_sketch_with_range(0, 1000);
    let compact_tuple_a = tuple_a.compact(true);
    let theta_same = theta_sketch_with_range(0, 1000);
    let compact_theta_same = theta_same.compact(true);
    let theta_overlap = theta_sketch_with_range(500, 1000);
    let compact_theta_overlap = theta_overlap.compact(true);

    let operator = TupleJaccardSimilarity::default();
    let expected_partial = 500.0 / 1500.0;

    for tuple in [
        TupleSketchView::from(&tuple_a),
        TupleSketchView::from(&compact_tuple_a),
    ] {
        for (theta, expected, equal) in [
            (
                ThetaSketchView::from(&theta_overlap),
                expected_partial,
                false,
            ),
            (
                ThetaSketchView::from(&compact_theta_overlap),
                expected_partial,
                false,
            ),
            (ThetaSketchView::from(&theta_same), 1.0, true),
            (ThetaSketchView::from(&compact_theta_same), 1.0, true),
        ] {
            assert_jaccard_exact(operator.compute_with_theta(tuple, theta).unwrap(), expected);
            assert_eq!(
                operator.exactly_equal_with_theta(tuple, theta).unwrap(),
                equal
            );
        }
    }
}

#[test]
fn test_with_theta_estimation_mode_matches_tuple_compute() {
    let tuple_a = tuple_sketch_with_range(0, 10000);
    let tuple_b = tuple_sketch_with_range(5000, 10000);
    let theta_b = theta_sketch_with_range(5000, 10000);

    let operator = TupleJaccardSimilarity::default();
    let expected = operator.compute(&tuple_a, &tuple_b).unwrap();
    for actual in [
        operator.compute_with_theta(&tuple_a, &theta_b).unwrap(),
        operator
            .compute_with_theta(&tuple_a.compact(true), &theta_b.compact(true))
            .unwrap(),
    ] {
        assert_eq!(actual.lower_bound(), expected.lower_bound());
        assert_eq!(actual.estimate(), expected.estimate());
        assert_eq!(actual.upper_bound(), expected.upper_bound());
    }
    assert!(
        !operator
            .exactly_equal_with_theta(&tuple_a, &theta_b)
            .unwrap()
    );
}

#[test]
fn test_with_theta_empty_and_no_retained_entries() {
    let empty_tuple = TupleSketchBuilder::default().build::<u64>().unwrap();
    let empty_theta = ThetaSketchBuilder::default().build().unwrap();
    let non_empty_tuple = tuple_sketch_with_range(0, 100);
    let non_empty_theta = theta_sketch_with_range(0, 100);
    let no_entries_tuple = non_empty_sketch_without_retained_entries(1e-12, "apple");
    let no_entries_theta = non_empty_theta_sketch_without_retained_entries(1e-12, "banana");
    assert_eq!(no_entries_tuple.theta64(), no_entries_theta.theta64());

    let operator = TupleJaccardSimilarity::default();
    for (tuple, theta, expected, equal) in [
        (&empty_tuple, &empty_theta, 1.0, true),
        (&empty_tuple, &non_empty_theta, 0.0, false),
        (&non_empty_tuple, &empty_theta, 0.0, false),
        (&no_entries_tuple, &no_entries_theta, 1.0, true),
        (&no_entries_tuple, &empty_theta, 0.0, false),
    ] {
        assert_jaccard_exact(operator.compute_with_theta(tuple, theta).unwrap(), expected);
        assert_eq!(
            operator.exactly_equal_with_theta(tuple, theta).unwrap(),
            equal
        );
    }

    let different_theta = non_empty_theta_sketch_without_retained_entries(2e-12, "orange");
    assert!(
        !operator
            .exactly_equal_with_theta(&no_entries_tuple, &different_theta)
            .unwrap()
    );
}

#[test]
fn test_with_theta_custom_seed_and_seed_mismatch() {
    let seed = 123;
    let empty_tuple = TupleSketchBuilder::default().build::<u64>().unwrap();
    let empty_theta = ThetaSketchBuilder::default().build().unwrap();
    let default_tuple = tuple_sketch_with_range(0, 1000);
    let default_theta = theta_sketch_with_range(0, 1000);
    let mut seeded_tuple = TupleSketchBuilder::default()
        .seed(seed)
        .build::<u64>()
        .unwrap();
    let mut seeded_theta = ThetaSketchBuilder::default().seed(seed).build().unwrap();
    for value in 0..1000u64 {
        seeded_tuple.update(value, 1u64);
        seeded_theta.update(value);
    }

    let seeded_operator = TupleJaccardSimilarity::with_seed(seed).unwrap();
    assert_jaccard_exact(
        seeded_operator
            .compute_with_theta(&seeded_tuple, &seeded_theta)
            .unwrap(),
        1.0,
    );
    assert!(
        seeded_operator
            .exactly_equal_with_theta(&seeded_tuple, &seeded_theta)
            .unwrap()
    );

    let default_operator = TupleJaccardSimilarity::default();
    for (tuple, theta) in [
        (&seeded_tuple, &default_theta),
        (&default_tuple, &seeded_theta),
    ] {
        assert_eq!(
            default_operator
                .compute_with_theta(tuple, theta)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(
            default_operator
                .exactly_equal_with_theta(tuple, theta)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
    }

    for (tuple, theta) in [(&empty_tuple, &seeded_theta), (&seeded_tuple, &empty_theta)] {
        assert_jaccard_exact(
            default_operator.compute_with_theta(tuple, theta).unwrap(),
            0.0,
        );
        assert!(
            !default_operator
                .exactly_equal_with_theta(tuple, theta)
                .unwrap()
        );
    }
}
