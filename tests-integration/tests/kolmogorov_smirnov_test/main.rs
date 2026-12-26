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
use datasketches::kll::KllSketch;
use datasketches::kolmogorov_smirnov as ks;
use datasketches::quantiles::QuantilesSketch;

#[test]
fn distance_counts_all_ties_on_both_sides() {
    let mut left = KllSketch::default();
    let mut right = QuantilesSketch::default();
    for item in [-2, 0, 0, 2, 3] {
        left.update(item);
    }
    for item in [0, 1, 1, 1, 7, 8] {
        right.update(item);
    }
    // The largest gap is at zero, where the CDFs are 3/5 and 1/6.
    assert_eq!(ks::distance(&left, &right), Some(13.0 / 30.0));
    assert_eq!(ks::distance(&right, &left), Some(13.0 / 30.0));
}

#[test]
fn distance_preserves_a_single_count_at_large_weights() {
    let mut left = KllSketch::default();
    let mut right = KllSketch::default();
    let weight = 1u64 << 60;
    left.update_with_weight(0, weight);
    left.update(1);
    right.update_with_weight(0, weight);
    assert_eq!(ks::distance(&left, &right), Some(1.0 / (weight + 1) as f64));
}

#[test]
fn retained_counts_can_change_the_decision_at_the_same_distance() {
    let mut weighted = KllSketch::default();
    weighted.update_with_weight(0, 1024);
    let mut repeated = KllSketch::default();
    let mut other = QuantilesSketch::default();
    for _ in 0..1024 {
        repeated.update(0);
        other.update(1);
    }

    assert_eq!(ks::distance(&weighted, &repeated), Some(0.0));
    assert_eq!(ks::distance(&weighted, &other), Some(1.0));
    assert!(ks::threshold(&weighted, &other, 0.05).unwrap().unwrap() > 1.0);
    assert!(!ks::test(&weighted, &other, 0.05).unwrap());
    assert!(ks::test(&repeated, &other, 0.05).unwrap());
    assert!(!ks::test(&other, &other, 0.05).unwrap());
}

#[test]
fn significance_level_is_checked_before_empty_inputs() {
    let empty = QuantilesSketch::default();
    let mut sketch = KllSketch::default();
    sketch.update(1);
    assert_eq!(ks::distance(&sketch, &empty), None);
    assert_eq!(ks::threshold(&empty, &sketch, 0.05).unwrap(), None);
    assert!(!ks::test(&sketch, &empty, 0.05).unwrap());
    for invalid in [0.0, 1.0, f64::NAN] {
        assert_eq!(
            ks::test(&empty, &sketch, invalid).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
    }
}
