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

use datasketches::aos::ArrayOfStringsANotB;
use datasketches::aos::ArrayOfStringsSketchBuilder;
use datasketches::error::ErrorKind;
use tests_integration::MAX_THETA;
use tests_integration::ZERO_HASH_SEED;

use crate::sketch_with_range;

#[test]
fn construction_validates_seed() {
    let error = ArrayOfStringsANotB::with_seed(ZERO_HASH_SEED).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
}

#[test]
fn difference_keeps_only_summaries_from_a() {
    let mut a = ArrayOfStringsSketchBuilder::default().build().unwrap();
    a.update("shared", ["from-a"]).unwrap();
    a.update("only-a", ["a"]).unwrap();
    let mut b = ArrayOfStringsSketchBuilder::default().build().unwrap();
    b.update("shared", ["from-b"]).unwrap();
    b.update("only-b", ["b"]).unwrap();

    let result = ArrayOfStringsANotB::default()
        .compute(&a, &b.compact(true), true)
        .unwrap();

    assert_eq!(result.num_retained(), 1);
    assert_eq!(result.iter().next().unwrap().summary().values(), &["a"]);
}

#[test]
fn empty_inputs_use_the_operator_seed() {
    let empty_other_seed = ArrayOfStringsSketchBuilder::default()
        .seed(2)
        .build()
        .unwrap();
    let non_empty = sketch_with_range(0, 10);
    let op = ArrayOfStringsANotB::default();

    let result = op.compute(&empty_other_seed, &non_empty, true).unwrap();
    assert!(result.is_empty());
    assert_eq!(result.seed_hash(), non_empty.seed_hash());
    assert_eq!(result.theta64(), MAX_THETA);

    let result = op.compute(&non_empty, &empty_other_seed, true).unwrap();
    assert_eq!(result.num_retained(), 10);
}

#[test]
fn non_empty_inputs_require_the_operator_seed() {
    let mut other_seed = ArrayOfStringsSketchBuilder::default()
        .seed(2)
        .build()
        .unwrap();
    other_seed.update("value", ["v"]).unwrap();
    let empty = ArrayOfStringsSketchBuilder::default().build().unwrap();
    let good = sketch_with_range(0, 10);
    let op = ArrayOfStringsANotB::default();

    let error = op.compute(&other_seed, &empty, true).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    let error = op.compute(&good, &other_seed, true).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
}
