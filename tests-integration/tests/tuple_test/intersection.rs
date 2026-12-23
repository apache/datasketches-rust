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

use datasketches::common::NumStdDev;
use datasketches::error::ErrorKind;
use datasketches::tuple::CompactTupleSketch;
use datasketches::tuple::SummaryCombinePolicy;
use datasketches::tuple::SummaryPolicy;
use datasketches::tuple::TupleIntersection;
use googletest::assert_that;
use googletest::prelude::all;
use googletest::prelude::ge;
use googletest::prelude::le;

use crate::default_tuple_sketch_builder;
use crate::tuple_sketch_with_range;

#[derive(Debug, Default, Clone, Copy)]
struct SumPolicy;

impl SummaryPolicy for SumPolicy {
    type Summary = u64;

    fn create(&self) -> Self::Summary {
        0
    }
}

impl SummaryCombinePolicy for SumPolicy {
    fn combine(&self, summary: &mut Self::Summary, other: &Self::Summary) {
        *summary += *other;
    }
}

#[test]
fn has_result_tracks_the_first_update() {
    let sketch = tuple_sketch_with_range(0, 10);
    let mut intersection = TupleIntersection::new(SumPolicy);

    assert!(!intersection.has_result());
    intersection.update(&sketch).unwrap();
    assert!(intersection.has_result());
    assert_eq!(intersection.to_sketch(true).unwrap().num_retained(), 10);
}

#[test]
fn result_before_first_update_returns_none() {
    let intersection = TupleIntersection::new(SumPolicy);
    assert!(intersection.to_sketch(true).is_none());
}

#[test]
fn overlap_combines_summaries() {
    let mut a = default_tuple_sketch_builder().build().unwrap();
    a.update("shared", 3u64);
    a.update("only_a", 100u64);
    let mut b = default_tuple_sketch_builder().build().unwrap();
    b.update("shared", 4u64);
    b.update("only_b", 200u64);

    let mut intersection = TupleIntersection::new(SumPolicy);
    intersection.update(&a).unwrap();
    intersection.update(&b).unwrap();
    let result = intersection.to_sketch(true).unwrap();

    assert_eq!(result.num_retained(), 1);
    assert_eq!(result.iter().next().unwrap().summary(), &7);
}

#[test]
fn accepts_mutable_and_compact_inputs() {
    let a = tuple_sketch_with_range(0, 1000);
    let b = tuple_sketch_with_range(500, 1000);

    let mut intersection = TupleIntersection::new(SumPolicy);
    intersection.update(&a).unwrap();
    intersection.update(&b.compact(true)).unwrap();

    assert_eq!(intersection.to_sketch(true).unwrap().num_retained(), 500);
}

#[test]
fn disjoint_result_is_terminally_empty() {
    let a = tuple_sketch_with_range(0, 100);
    let b = tuple_sketch_with_range(100, 100);
    let later = tuple_sketch_with_range(0, 100);

    let mut intersection = TupleIntersection::new(SumPolicy);
    intersection.update(&a).unwrap();
    intersection.update(&b).unwrap();
    intersection.update(&later).unwrap();

    let result = intersection.to_sketch(true).unwrap();
    assert!(result.is_empty());
    assert_eq!(result.num_retained(), 0);
}

#[test]
fn logically_non_empty_input_without_retained_entries_is_preserved() {
    let screened_value = (0u64..)
        .find(|candidate| {
            let mut sketch = default_tuple_sketch_builder()
                .sampling_probability(0.001)
                .build()
                .unwrap();
            sketch.update(*candidate, 1u64);
            !sketch.is_empty() && sketch.num_retained() == 0
        })
        .expect("failed to find a value screened out by the sampling theta");

    let mut sketch = default_tuple_sketch_builder()
        .sampling_probability(0.001)
        .build()
        .unwrap();
    sketch.update(screened_value, 1u64);

    let mut intersection = TupleIntersection::new(SumPolicy);
    intersection.update(&sketch).unwrap();
    let result = intersection.to_sketch(true).unwrap();

    assert!(!result.is_empty());
    assert_eq!(result.num_retained(), 0);
    assert_eq!(result.theta64(), sketch.theta64());
}

#[test]
fn only_non_empty_inputs_require_the_operator_seed() {
    let mut wrong_seed = default_tuple_sketch_builder().seed(2).build().unwrap();
    wrong_seed.update("value", 1u64);
    let empty = default_tuple_sketch_builder().seed(2).build().unwrap();
    let a = tuple_sketch_with_range(0, 10);
    let disjoint = tuple_sketch_with_range(10, 10);

    for input in [&empty, &disjoint] {
        let mut intersection = TupleIntersection::new(SumPolicy);
        intersection.update(&a).unwrap();
        intersection.update(input).unwrap();
        assert!(intersection.to_sketch(true).unwrap().is_empty());

        let err = intersection.update(&wrong_seed).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidArgument);
        assert!(intersection.has_result());
        assert!(intersection.to_sketch(true).unwrap().is_empty());
    }
}

#[test]
fn failed_updates_preserve_intersection() {
    let exact = tuple_sketch_with_range(0, 32);
    let mut wrong_seed = default_tuple_sketch_builder().seed(2).build().unwrap();
    wrong_seed.update("value", 1u64);
    let mut sampled = default_tuple_sketch_builder()
        .sampling_probability(0.5)
        .build()
        .unwrap();
    for key in 0..32u64 {
        sampled.update(key, 1u64);
    }

    // Duplicate the first hash in the second entry after the three-word preamble.
    let mut bytes = sampled.compact(false).serialize();
    bytes.copy_within(24..32, 40);
    let corrupt = CompactTupleSketch::<u64>::deserialize(&bytes).unwrap();
    assert!(corrupt.theta64() < exact.theta64());

    let expected = exact.compact(true);
    for invalid in [wrong_seed.compact(false), corrupt] {
        let mut intersection = TupleIntersection::new(SumPolicy);
        let err = intersection.update(&invalid).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidArgument);
        assert!(!intersection.has_result());
        assert!(intersection.to_sketch(true).is_none());

        intersection.update(&exact).unwrap();
        let err = intersection.update(&invalid).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidArgument);
        assert!(intersection.has_result());
        let result = intersection.to_sketch(true).unwrap();
        assert_eq!(result.theta64(), expected.theta64());
        assert_eq!(result.num_retained(), expected.num_retained());
        assert_eq!(
            result
                .iter()
                .map(|e| (e.hash(), *e.summary()))
                .collect::<Vec<_>>(),
            expected
                .iter()
                .map(|e| (e.hash(), *e.summary()))
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn result_ordering_follows_the_request() {
    let input = tuple_sketch_with_range(0, 1_000);
    let mut intersection = TupleIntersection::new(SumPolicy);
    intersection.update(&input).unwrap();

    let ordered = intersection.to_sketch(true).unwrap();
    let unordered = intersection.to_sketch(false).unwrap();
    assert!(ordered.is_ordered());
    assert!(!unordered.is_ordered());

    let mut expected: Vec<_> = unordered
        .iter()
        .map(|entry| (entry.hash(), *entry.summary()))
        .collect();
    expected.sort_unstable();
    let actual: Vec<_> = ordered
        .iter()
        .map(|entry| (entry.hash(), *entry.summary()))
        .collect();
    assert_eq!(actual, expected);
}

#[test]
fn estimation_bounds_cover_the_true_intersection() {
    let mut a = default_tuple_sketch_builder().lg_k(8).build().unwrap();
    let mut b = default_tuple_sketch_builder().lg_k(8).build().unwrap();
    for value in 0..50_000 {
        a.update(value, 1u64);
    }
    for value in 25_000..75_000 {
        b.update(value, 1u64);
    }

    let mut intersection = TupleIntersection::new(SumPolicy);
    intersection.update(&a).unwrap();
    intersection.update(&b).unwrap();
    let result = intersection.to_sketch(true).unwrap();
    let lower = result.lower_bound(NumStdDev::Three);
    let upper = result.upper_bound(NumStdDev::Three);

    assert!(result.is_estimation_mode());
    assert_that!(25_000.0, all!(ge(lower), le(upper)));
}
