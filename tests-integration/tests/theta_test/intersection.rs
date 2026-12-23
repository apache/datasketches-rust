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
use datasketches::theta::CompactThetaSketch;
use datasketches::theta::ThetaIntersection;
use datasketches::theta::ThetaSketch;
use datasketches::theta::ThetaSketchBuilder;
use datasketches::theta::ThetaSketchView;
use googletest::assert_that;
use googletest::prelude::ge;
use googletest::prelude::near;
use googletest::prelude::none;

fn sketch_with_range(start: u64, count: u64) -> ThetaSketch {
    let mut sketch = ThetaSketchBuilder::default().build().unwrap();
    for i in 0..count {
        sketch.update(start + i);
    }
    sketch
}

#[test]
fn test_has_result_state_machine() {
    let mut a = ThetaSketchBuilder::default().build().unwrap();
    a.update("x");

    let mut i = ThetaIntersection::default();
    assert!(!i.has_result());
    i.update(&a).unwrap();
    assert!(i.has_result());
    assert_that!(i.to_sketch(true).unwrap().estimate(), ge(1.0));
}

#[test]
fn test_result_before_first_update_returns_none() {
    let i = ThetaIntersection::with_seed(123).unwrap();
    assert_that!(i.to_sketch(true), none());
}

#[test]
fn test_update_accepts_compact_sketch() {
    let mut a = ThetaSketchBuilder::default().build().unwrap();
    a.update("x");
    a.update("y");

    let mut b = ThetaSketchBuilder::default().build().unwrap();
    b.update("y");
    b.update("z");

    let mut i = ThetaIntersection::default();
    i.update(&a.compact(true)).unwrap();
    i.update(&b).unwrap();

    let r = i.to_sketch(true).unwrap();
    assert_eq!(r.estimate(), 1.0);
    assert!(r.is_ordered());

    let mut c = ThetaSketchBuilder::default().build().unwrap();
    c.update("a");
    c.update("b");
    c.update("c");

    i.update(&c.compact(false)).unwrap();

    let r = i.to_sketch(false).unwrap();
    assert_eq!(r.estimate(), 0.0);
    assert!(r.is_empty());
    assert!(r.is_ordered());
}

#[test]
fn test_seed_mismatch_behaviour_for_empty_sketch() {
    let empty_other_seed = ThetaSketchBuilder::default().seed(2).build().unwrap();
    let mut i = ThetaIntersection::with_seed(1).unwrap();

    i.update(&empty_other_seed).unwrap();
    assert!(i.has_result());
    let r = i.to_sketch(true).unwrap();
    assert!(r.is_empty());
}

#[test]
fn test_seed_mismatch_behaviour() {
    let mut wrong_seed = ThetaSketchBuilder::default().seed(2).build().unwrap();
    wrong_seed.update("value");
    let empty = ThetaSketchBuilder::default().seed(2).build().unwrap();
    let a = sketch_with_range(0, 10);
    let disjoint = sketch_with_range(10, 10);

    for input in [&empty, &disjoint] {
        let mut intersection = ThetaIntersection::default();
        intersection.update(&a).unwrap();
        intersection.update(input).unwrap();
        assert!(intersection.to_sketch(true).unwrap().is_empty());

        let err = intersection.update(&wrong_seed).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidArgument);
        assert!(intersection.has_result());
        assert!(intersection.to_sketch(true).unwrap().is_empty());

        intersection.update(&a).unwrap();
        assert!(intersection.to_sketch(true).unwrap().is_empty());
    }
}

#[test]
fn test_failed_updates_preserve_intersection() {
    let exact = sketch_with_range(0, 32);
    let mut wrong_seed = ThetaSketchBuilder::default().seed(2).build().unwrap();
    wrong_seed.update("value");
    let mut sampled = ThetaSketchBuilder::default()
        .sampling_probability(0.5)
        .build()
        .unwrap();
    for key in 0..32u64 {
        sampled.update(key);
    }

    // Duplicate the first hash in the second entry after the three-word preamble.
    let mut bytes = sampled.compact(false).serialize();
    bytes.copy_within(24..32, 32);
    let corrupt = CompactThetaSketch::deserialize(&bytes).unwrap();
    assert!(corrupt.theta64() < exact.theta64());

    let expected = exact.compact(true);
    for invalid in [wrong_seed.compact(false), corrupt] {
        let mut intersection = ThetaIntersection::default();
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
            result.iter().map(|e| e.hash()).collect::<Vec<_>>(),
            expected.iter().map(|e| e.hash()).collect::<Vec<_>>()
        );
    }
}

#[test]
fn test_result_ordering() {
    let a = sketch_with_range(0, 1_000);
    let mut i = ThetaIntersection::default();
    i.update(&a).unwrap();

    let unordered = i.to_sketch(false).unwrap();
    let ordered = i.to_sketch(true).unwrap();
    assert!(!unordered.is_ordered());
    assert!(ordered.is_ordered());

    let mut expected: Vec<u64> = unordered.iter().map(|entry| entry.hash()).collect();
    expected.sort_unstable();
    let actual: Vec<u64> = ordered.iter().map(|entry| entry.hash()).collect();
    assert_eq!(actual, expected);
}

#[test]
fn test_empty_update_twice() {
    let empty = ThetaSketchBuilder::default().build().unwrap();
    let mut i = ThetaIntersection::default();

    i.update(&empty).unwrap();
    let r1 = i.to_sketch(true).unwrap();
    assert_eq!(r1.num_retained(), 0);
    assert!(r1.is_empty());
    assert!(!r1.is_estimation_mode());
    assert_eq!(r1.estimate(), 0.0);

    i.update(&empty).unwrap();
    let r2 = i.to_sketch(true).unwrap();
    assert_eq!(r2.num_retained(), 0);
    assert!(r2.is_empty());
    assert!(!r2.is_estimation_mode());
    assert_eq!(r2.estimate(), 0.0);
}

#[test]
fn test_non_empty_no_retained_keys() {
    let mut s = ThetaSketchBuilder::default()
        .sampling_probability(0.001)
        .build()
        .unwrap();
    s.update(1u64);

    let mut i = ThetaIntersection::default();
    i.update(&s).unwrap();
    let r1 = i.to_sketch(true).unwrap();
    assert_eq!(r1.num_retained(), 0);
    assert!(!r1.is_empty());
    assert!(r1.is_estimation_mode());
    assert_that!(r1.theta(), near(0.001, 1e-10));
    assert_eq!(r1.estimate(), 0.0);

    i.update(&s).unwrap();
    let r2 = i.to_sketch(true).unwrap();
    assert_eq!(r2.num_retained(), 0);
    assert!(!r2.is_empty());
    assert!(r2.is_estimation_mode());
    assert_that!(r2.theta(), near(0.001, 1e-10));
    assert_eq!(r2.estimate(), 0.0);
}

#[test]
fn test_exact_half_overlap() {
    let s1 = sketch_with_range(0, 1000);
    let s2 = sketch_with_range(500, 1000);
    let c1 = s1.compact(true);
    let c2 = s2.compact(true);

    for (left, right) in [
        (ThetaSketchView::from(&s1), ThetaSketchView::from(&s2)),
        ((&c1).into(), (&c2).into()),
    ] {
        let mut i = ThetaIntersection::default();
        i.update(left).unwrap();
        i.update(right).unwrap();
        let r = i.to_sketch(true).unwrap();

        assert!(!r.is_empty());
        assert!(!r.is_estimation_mode());
        assert_eq!(r.estimate(), 500.0);
    }
}

#[test]
fn test_exact_disjoint() {
    let s1 = sketch_with_range(0, 1000);
    let s2 = sketch_with_range(1000, 1000);
    let c1 = s1.compact(true);
    let c2 = s2.compact(true);

    for (left, right) in [
        (ThetaSketchView::from(&s1), ThetaSketchView::from(&s2)),
        ((&c1).into(), (&c2).into()),
    ] {
        let mut i = ThetaIntersection::default();
        i.update(left).unwrap();
        i.update(right).unwrap();
        let r = i.to_sketch(true).unwrap();

        assert!(r.is_empty());
        assert!(!r.is_estimation_mode());
        assert_eq!(r.estimate(), 0.0);
    }
}

#[test]
fn test_estimation_half_overlap() {
    let s1 = sketch_with_range(0, 10000);
    let s2 = sketch_with_range(5000, 10000);
    let c1 = s1.compact(true);
    let c2 = s2.compact(true);

    for (left, right) in [
        (ThetaSketchView::from(&s1), ThetaSketchView::from(&s2)),
        ((&c1).into(), (&c2).into()),
    ] {
        let mut i = ThetaIntersection::default();
        i.update(left).unwrap();
        i.update(right).unwrap();
        let r = i.to_sketch(true).unwrap();

        assert!(!r.is_empty());
        assert!(r.is_estimation_mode());
        assert_that!(r.estimate(), near(5000.0, 5000.0 * 0.02));
    }
}

#[test]
fn test_estimation_half_overlap_ordered_deserialized_compact() {
    let s1 = sketch_with_range(0, 10000);
    let s2 = sketch_with_range(5000, 10000);
    let c1 = CompactThetaSketch::deserialize(&s1.compact(true).serialize()).unwrap();
    let c2 = CompactThetaSketch::deserialize(&s2.compact(true).serialize()).unwrap();

    let mut i = ThetaIntersection::default();
    i.update(&c1).unwrap();
    i.update(&c2).unwrap();
    let r = i.to_sketch(true).unwrap();

    assert!(!r.is_empty());
    assert!(r.is_estimation_mode());
    assert_that!(r.estimate(), near(5000.0, 5000.0 * 0.02));
}

#[test]
fn test_estimation_disjoint() {
    let s1 = sketch_with_range(0, 10000);
    let s2 = sketch_with_range(10000, 10000);
    let c1 = s1.compact(true);
    let c2 = s2.compact(true);

    for (left, right) in [
        (ThetaSketchView::from(&s1), ThetaSketchView::from(&s2)),
        ((&c1).into(), (&c2).into()),
    ] {
        let mut i = ThetaIntersection::default();
        i.update(left).unwrap();
        i.update(right).unwrap();
        let r = i.to_sketch(true).unwrap();

        assert!(!r.is_empty());
        assert!(r.is_estimation_mode());
        assert_eq!(r.estimate(), 0.0);
    }
}
