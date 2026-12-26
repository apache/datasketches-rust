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

use datasketches::aos::ArrayOfStringsSketchBuilder;
use datasketches::aos::ArrayOfStringsUnionBuilder;
use datasketches::error::ErrorKind;
use tests_integration::MAX_THETA;
use tests_integration::ZERO_HASH_SEED;

use crate::sketch_with_range;

#[test]
fn builder_validates_configuration_at_build() {
    for error in [
        ArrayOfStringsUnionBuilder::default()
            .lg_k(3)
            .build()
            .unwrap_err(),
        ArrayOfStringsUnionBuilder::default()
            .lg_k(27)
            .build()
            .unwrap_err(),
        ArrayOfStringsUnionBuilder::default()
            .sampling_probability(-0.1)
            .build()
            .unwrap_err(),
        ArrayOfStringsUnionBuilder::default()
            .seed(ZERO_HASH_SEED)
            .build()
            .unwrap_err(),
    ] {
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    }
    ArrayOfStringsUnionBuilder::default()
        .lg_k(4)
        .build()
        .unwrap();
}

#[test]
fn union_keeps_the_first_seen_summary_for_shared_keys() {
    let mut a = ArrayOfStringsSketchBuilder::default().build().unwrap();
    a.update("shared", ["from-a"]).unwrap();
    a.update("only-a", ["a"]).unwrap();
    let mut b = ArrayOfStringsSketchBuilder::default().build().unwrap();
    b.update("shared", ["from-b"]).unwrap();
    b.update("only-b", ["b"]).unwrap();

    let mut union = ArrayOfStringsUnionBuilder::default().build().unwrap();
    union.update(&a).unwrap();
    union.update(&b.compact(true)).unwrap();
    let result = union.to_sketch(true);

    assert_eq!(result.num_retained(), 3);
    let mut summaries: Vec<_> = result
        .iter()
        .map(|entry| entry.summary().values().to_vec())
        .collect();
    summaries.sort();
    assert_eq!(
        summaries,
        [
            vec!["a".to_string()],
            vec!["b".to_string()],
            vec!["from-a".to_string()],
        ]
    );
}

#[test]
fn union_rejects_incompatible_inputs_without_mutation() {
    let input = sketch_with_range(0, 10);
    let mut wrong_seed = ArrayOfStringsSketchBuilder::default()
        .seed(2)
        .build()
        .unwrap();
    wrong_seed.update(100_u64, ["x"]).unwrap();

    let mut union = ArrayOfStringsUnionBuilder::default().build().unwrap();
    union.update(&input).unwrap();
    let expected = union.to_sketch(true).serialize();

    let error = union.update(&wrong_seed).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    assert_eq!(union.to_sketch(true).serialize(), expected);
}

#[test]
fn reset_restores_the_initial_empty_state() {
    let input = sketch_with_range(0, 100);
    let mut union = ArrayOfStringsUnionBuilder::default()
        .sampling_probability(0.5)
        .build()
        .unwrap();
    union.update(&input).unwrap();
    assert!(!union.to_sketch(true).is_empty());

    union.reset();
    let result = union.to_sketch(false);
    assert!(result.is_empty());
    assert_eq!(result.theta64(), MAX_THETA);
    assert_eq!(result.estimate(), 0.0);
}
