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
use datasketches::jaccard_similarity::Jaccard;
use datasketches::theta::ThetaSketchBuilder;
use datasketches::tuple::TupleSketchBuilder;
use tests_integration::ZERO_HASH_SEED;

fn bounds(result: JaccardSimilarity) -> [f64; 3] {
    [
        result.lower_bound(),
        result.estimate(),
        result.upper_bound(),
    ]
}

#[test]
fn exact_similarity_uses_keys_across_families() {
    let mut theta = ThetaSketchBuilder::default().build().unwrap();
    let mut tuple = TupleSketchBuilder::default().build::<u64>().unwrap();
    let mut other = TupleSketchBuilder::default().build::<i64>().unwrap();
    for key in [1, 2] {
        theta.update(key);
        tuple.update(key, 42);
        other.update(key, -1);
    }
    let op = Jaccard::default();
    let compact = tuple.compact(true);
    assert_eq!(bounds(op.compute(&theta, &compact).unwrap()), [1.0; 3]);
    assert!(op.exactly_equal(&compact, &theta).unwrap());
    assert!(op.exactly_equal(&other, &tuple).unwrap());
    assert_eq!(bounds(op.compute(&tuple, &other).unwrap()), [1.0; 3]);

    tuple.update(3, 1);
    assert_eq!(bounds(op.compute(&tuple, &theta).unwrap()), [2.0 / 3.0; 3]);
    assert!(!op.exactly_equal(&theta, &tuple).unwrap());

    let mut disjoint = ThetaSketchBuilder::default().build().unwrap();
    disjoint.update(3);
    assert_eq!(bounds(op.compute(&disjoint, &theta).unwrap()), [0.0; 3]);
    assert!(!op.exactly_equal(&disjoint, &theta).unwrap());
}

#[test]
fn sampled_comparisons_match_the_same_keys_in_theta() {
    let seed = 123;
    let mut a = ThetaSketchBuilder::default().seed(seed).build().unwrap();
    let mut b = ThetaSketchBuilder::default().seed(seed).build().unwrap();
    let mut tuple = TupleSketchBuilder::default()
        .seed(seed)
        .build::<u64>()
        .unwrap();
    for key in 0..10_000u64 {
        a.update(key);
        b.update(key + 5000);
        tuple.update(key + 5000, 1);
    }

    let op = Jaccard::with_seed(seed).unwrap();
    let expected = bounds(op.compute(&a, &b).unwrap());
    assert!(expected[0] < expected[1] && expected[1] < expected[2]);
    assert!((expected[1] - 1.0 / 3.0).abs() < 0.01);
    let compact = a.compact(true);
    assert_eq!(
        bounds(op.compute(&compact, tuple.as_view()).unwrap()),
        expected
    );
    assert_eq!(
        bounds(op.compute(&tuple.compact(false), &a).unwrap()),
        expected
    );
    assert!(!op.exactly_equal(&tuple, &a).unwrap());
}

#[test]
fn only_non_empty_pairs_require_matching_seed_hashes() {
    assert_eq!(
        Jaccard::with_seed(ZERO_HASH_SEED).unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
    let op = Jaccard::default();
    let mut theta = ThetaSketchBuilder::default().build().unwrap();
    let mut tuple = TupleSketchBuilder::default()
        .seed(123)
        .build::<u64>()
        .unwrap();
    assert_eq!(bounds(op.compute(&theta, &tuple).unwrap()), [1.0; 3]);
    assert!(op.exactly_equal(&theta, &tuple).unwrap());
    tuple.update(1, 1);
    assert_eq!(bounds(op.compute(&tuple, &theta).unwrap()), [0.0; 3]);
    assert!(!op.exactly_equal(&theta, &tuple).unwrap());

    theta.update(1);
    for err in [
        op.compute(&theta, &tuple).unwrap_err(),
        op.compute(&tuple, &theta).unwrap_err(),
        op.exactly_equal(&theta, &tuple).unwrap_err(),
        op.exactly_equal(&tuple, &theta).unwrap_err(),
    ] {
        assert_eq!(err.kind(), ErrorKind::InvalidArgument);
    }
}

#[test]
fn non_empty_sketches_without_retained_keys_still_compare_theta() {
    let mut theta = ThetaSketchBuilder::default()
        .sampling_probability(1e-12)
        .build()
        .unwrap();
    theta.update("apple");
    let make_tuple = |p| {
        let mut sketch = TupleSketchBuilder::default()
            .sampling_probability(p)
            .build::<u64>()
            .unwrap();
        sketch.update("banana", 1);
        sketch
    };
    let same = make_tuple(1e-12);
    let different = make_tuple(2e-12);
    let op = Jaccard::default();
    assert_eq!(bounds(op.compute(&theta, &same).unwrap()), [1.0; 3]);
    assert!(op.exactly_equal(&theta, &same).unwrap());
    assert_eq!(
        bounds(op.compute(&theta, &different).unwrap()),
        [0.0, 0.5, 1.0]
    );
    assert!(!op.exactly_equal(&theta, &different).unwrap());
}
