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

use datasketches::aod::ArrayOfNumbersIntersection;
use datasketches::aod::ArrayOfNumbersSketchBuilder;
use datasketches::aod::ArrayOfNumbersValue;
use datasketches::error::ErrorKind;
use tests_integration::ZERO_HASH_SEED;

use crate::sketch_with_range;

fn sum<T: ArrayOfNumbersValue>(existing: &mut [T], incoming: &[T]) {
    for (value, delta) in existing.iter_mut().zip(incoming) {
        *value += *delta;
    }
}

#[test]
fn construction_validates_num_values_and_seed() {
    let error = ArrayOfNumbersIntersection::new(0, sum::<f64>).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    let error = ArrayOfNumbersIntersection::with_seed(1, sum::<f64>, ZERO_HASH_SEED).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
}

#[test]
fn result_before_first_update_returns_none() {
    let intersection = ArrayOfNumbersIntersection::new(1, sum::<f64>).unwrap();
    assert!(!intersection.has_result());
    assert!(intersection.to_sketch(true).is_none());
}

#[test]
fn custom_combiner_controls_shared_values() {
    let mut a = ArrayOfNumbersSketchBuilder::default()
        .num_values(2)
        .build::<f64>()
        .unwrap();
    a.update("shared", [3.0, 9.0]).unwrap();
    a.update("only_a", [100.0, 100.0]).unwrap();
    let mut b = ArrayOfNumbersSketchBuilder::default()
        .num_values(2)
        .build::<f64>()
        .unwrap();
    b.update("shared", [4.0, 8.0]).unwrap();
    b.update("only_b", [200.0, 200.0]).unwrap();

    let weight = 0.5;
    let mut intersection = ArrayOfNumbersIntersection::new(2, |existing, incoming| {
        for (value, other) in existing.iter_mut().zip(incoming) {
            *value += weight * other;
        }
    })
    .unwrap();
    intersection.update(&a).unwrap();
    intersection.update(&b.compact(true)).unwrap();
    let result = intersection.to_sketch(true).unwrap();

    assert_eq!(result.num_retained(), 1);
    assert_eq!(result.iter().next().unwrap().values(), &[5.0, 13.0]);
}

#[test]
fn sum_combiner_accumulates_shared_values() {
    let mut a = ArrayOfNumbersSketchBuilder::default()
        .build::<f64>()
        .unwrap();
    a.update("shared", [3.0]).unwrap();
    let mut b = ArrayOfNumbersSketchBuilder::default()
        .build::<f64>()
        .unwrap();
    b.update("shared", [4.0]).unwrap();

    let mut intersection = ArrayOfNumbersIntersection::new(1, sum).unwrap();
    intersection.update(&a).unwrap();
    intersection.update(&b).unwrap();
    let result = intersection.to_sketch(true).unwrap();
    assert_eq!(result.iter().next().unwrap().values(), &[7.0]);

    let mut a = ArrayOfNumbersSketchBuilder::default()
        .num_values(2)
        .build::<f32>()
        .unwrap();
    a.update("shared", [1.0, 2.0]).unwrap();
    a.update("only_a", [3.0, 4.0]).unwrap();
    let mut b = ArrayOfNumbersSketchBuilder::default()
        .num_values(2)
        .build::<f32>()
        .unwrap();
    b.update("shared", [10.0, 20.0]).unwrap();
    b.update("only_b", [30.0, 40.0]).unwrap();
    let mut intersection = ArrayOfNumbersIntersection::new(2, sum).unwrap();
    intersection.update(&a).unwrap();
    intersection.update(&b).unwrap();
    let result = intersection.to_sketch(true).unwrap();
    assert_eq!(result.num_retained(), 1);
    assert_eq!(result.iter().next().unwrap().values(), &[11.0, 22.0]);
}

#[test]
fn disjoint_result_is_empty_and_later_inputs_still_require_compatibility() {
    let a = sketch_with_range(0, 100, 2);
    let b = sketch_with_range(100, 100, 2);
    let wrong_num_values = sketch_with_range(0, 1, 1);
    let mut wrong_seed = ArrayOfNumbersSketchBuilder::default()
        .num_values(2)
        .seed(2)
        .build::<f64>()
        .unwrap();
    wrong_seed.update(0_u64, [1.0, 1.0]).unwrap();

    let mut intersection = ArrayOfNumbersIntersection::new(2, sum).unwrap();
    intersection.update(&a).unwrap();
    intersection.update(&b).unwrap();
    let result = intersection.to_sketch(true).unwrap();
    assert!(result.is_empty());

    let error = intersection.update(&wrong_num_values).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    let error = intersection.update(&wrong_seed).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
}
