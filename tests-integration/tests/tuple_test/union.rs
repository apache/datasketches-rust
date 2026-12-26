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
use datasketches::tuple::TupleSketchBuilder;
use datasketches::tuple::TupleUnionBuilder;
use googletest::assert_that;
use googletest::prelude::all;
use googletest::prelude::ge;
use googletest::prelude::le;
use tests_integration::MAX_THETA;
use tests_integration::ZERO_HASH_SEED;

use crate::tuple_sketch_with_range;

#[test]
fn builder_validates_configuration_at_build() {
    let error = TupleUnionBuilder::default()
        .lg_k(3)
        .build::<u64>()
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);

    let error = TupleUnionBuilder::default()
        .lg_k(27)
        .build::<u64>()
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    TupleUnionBuilder::default().lg_k(4).build::<u64>().unwrap();

    let error = TupleUnionBuilder::default()
        .sampling_probability(-0.1)
        .build::<u64>()
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);

    let error = TupleUnionBuilder::default()
        .seed(ZERO_HASH_SEED)
        .build::<u64>()
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
}

#[test]
fn union_combines_overlapping_summaries() {
    let mut a = TupleSketchBuilder::default().build::<u64>().unwrap();
    a.update("shared", 3u64);
    a.update("only_a", 1u64);
    let mut b = TupleSketchBuilder::default().build::<u64>().unwrap();
    b.update("shared", 4u64);
    b.update("only_b", 1u64);

    let mut union = TupleUnionBuilder::default().build::<u64>().unwrap();
    union.update(&a).unwrap();
    union.update(&b).unwrap();
    let result = union.to_sketch(true);

    let mut summaries: Vec<u64> = result.iter().map(|entry| *entry.summary()).collect();
    summaries.sort_unstable();
    assert_eq!(result.num_retained(), 3);
    assert_eq!(summaries, [1, 1, 7]);
}

#[test]
fn accepts_mutable_and_compact_inputs() {
    let a = tuple_sketch_with_range(0, 500);
    let b = tuple_sketch_with_range(250, 500);

    let mut union = TupleUnionBuilder::default().build::<u64>().unwrap();
    union.update(&a).unwrap();
    union.update(&b.compact(true)).unwrap();

    assert_eq!(union.to_sketch(true).num_retained(), 750);
}

#[test]
fn reset_restores_the_initial_empty_state() {
    let input = tuple_sketch_with_range(0, 100);
    let mut union = TupleUnionBuilder::default()
        .sampling_probability(0.5)
        .build::<u64>()
        .unwrap();

    let initial = union.to_sketch(false);
    assert!(initial.is_empty());
    assert!(initial.is_ordered());
    assert_eq!(initial.theta64(), MAX_THETA);
    assert!(!initial.is_estimation_mode());
    union.update(&input).unwrap();
    assert!(!union.to_sketch(true).is_empty());

    union.reset();
    let result = union.to_sketch(false);
    assert!(result.is_empty());
    assert!(result.is_ordered());
    assert_eq!(result.theta64(), MAX_THETA);
    assert!(!result.is_estimation_mode());
    assert_eq!(result.estimate(), 0.0);
}

#[test]
fn non_empty_input_requires_the_union_seed() {
    let mut input = TupleSketchBuilder::default()
        .seed(1)
        .build::<u64>()
        .unwrap();
    input.update("value", 1u64);
    let mut union = TupleUnionBuilder::default().seed(2).build::<u64>().unwrap();

    let err = union.update(&input).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidArgument);
}

#[test]
fn custom_combiner_controls_overlapping_summaries() {
    let mut a = TupleSketchBuilder::default().build::<u64>().unwrap();
    a.update("shared", 3u64);
    let mut b = TupleSketchBuilder::default().build::<u64>().unwrap();
    b.update("shared", 9u64);

    let weight = 2;
    let mut union = TupleUnionBuilder::default()
        .build_with(|existing: &mut u64, incoming| *existing += weight * *incoming)
        .unwrap();
    union.update(&a).unwrap();
    union.update(&b).unwrap();

    assert_eq!(union.to_sketch(true).iter().next().unwrap().summary(), &21);

    union.reset();
    union.update(&b).unwrap();
    union.update(&a).unwrap();
    assert_eq!(union.to_sketch(true).iter().next().unwrap().summary(), &15);
}

#[test]
fn result_ordering_follows_the_request() {
    let input = tuple_sketch_with_range(0, 1_000);
    let mut union = TupleUnionBuilder::default().build::<u64>().unwrap();
    union.update(&input).unwrap();

    let ordered = union.to_sketch(true);
    let unordered = union.to_sketch(false);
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
fn estimation_bounds_cover_the_true_union() {
    let mut a = TupleSketchBuilder::default()
        .lg_k(8)
        .build::<u64>()
        .unwrap();
    let mut b = TupleSketchBuilder::default()
        .lg_k(8)
        .build::<u64>()
        .unwrap();
    for value in 0..50_000 {
        a.update(value, 1u64);
    }
    for value in 25_000..75_000 {
        b.update(value, 1u64);
    }

    let mut union = TupleUnionBuilder::default().lg_k(8).build::<u64>().unwrap();
    union.update(&a).unwrap();
    union.update(&b).unwrap();
    let result = union.to_sketch(true);
    let lower = result.lower_bound(NumStdDev::Three);
    let upper = result.upper_bound(NumStdDev::Three);

    assert!(result.is_estimation_mode());
    assert_that!(75_000.0, all!(ge(lower), le(upper)));
}
