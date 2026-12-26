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

use datasketches::aos::ArrayOfStringsIntersection;
use datasketches::aos::ArrayOfStringsSketchBuilder;
use datasketches::error::ErrorKind;
use tests_integration::ZERO_HASH_SEED;

use crate::sketch_with_range;

#[test]
fn construction_validates_seed() {
    let error = ArrayOfStringsIntersection::with_seed(ZERO_HASH_SEED).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
}

#[test]
fn result_before_first_update_returns_none() {
    let intersection = ArrayOfStringsIntersection::new();
    assert!(!intersection.has_result());
    assert!(intersection.to_sketch(true).is_none());
}

#[test]
fn intersection_keeps_the_first_seen_summary_for_shared_keys() {
    let mut a = ArrayOfStringsSketchBuilder::default().build().unwrap();
    a.update("shared", ["from-a"]).unwrap();
    a.update("only-a", ["a"]).unwrap();
    let mut b = ArrayOfStringsSketchBuilder::default().build().unwrap();
    b.update("shared", ["from-b"]).unwrap();
    b.update("only-b", ["b"]).unwrap();

    let mut intersection = ArrayOfStringsIntersection::default();
    intersection.update(&a).unwrap();
    intersection.update(&b.compact(true)).unwrap();
    let result = intersection.to_sketch(true).unwrap();

    assert_eq!(result.num_retained(), 1);
    assert_eq!(
        result.iter().next().unwrap().summary().values(),
        &["from-a"]
    );
}

#[test]
fn disjoint_result_is_empty_and_later_inputs_still_require_compatibility() {
    let a = sketch_with_range(0, 100);
    let b = sketch_with_range(100, 100);
    let mut wrong_seed = ArrayOfStringsSketchBuilder::default()
        .seed(2)
        .build()
        .unwrap();
    wrong_seed.update(0_u64, ["x"]).unwrap();

    let mut intersection = ArrayOfStringsIntersection::default();
    intersection.update(&a).unwrap();
    intersection.update(&b).unwrap();
    let result = intersection.to_sketch(true).unwrap();
    assert!(result.is_empty());

    let error = intersection.update(&wrong_seed).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
}
