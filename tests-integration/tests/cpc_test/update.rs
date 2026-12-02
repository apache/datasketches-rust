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
use datasketches::cpc::CpcSketch;
use datasketches::error::ErrorKind;
use googletest::assert_that;
use googletest::prelude::ge;
use googletest::prelude::le;
use googletest::prelude::near;

const RELATIVE_ERROR_FOR_LG_K_11: f64 = 0.02;

#[test]
fn test_empty() {
    let sketch = CpcSketch::new(11).unwrap();
    assert!(sketch.is_empty());
    assert_eq!(sketch.estimate(), 0.0);
    assert_eq!(sketch.lower_bound(NumStdDev::One), 0.0);
    assert_eq!(sketch.upper_bound(NumStdDev::One), 0.0);
}

#[test]
fn test_one_value() {
    let mut sketch = CpcSketch::new(11).unwrap();
    sketch.update(1);
    assert!(!sketch.is_empty());
    assert_eq!(sketch.estimate(), 1.0);
    assert_that!(sketch.estimate(), ge(sketch.lower_bound(NumStdDev::One)));
    assert_that!(sketch.estimate(), le(sketch.upper_bound(NumStdDev::One)));
}

#[test]
fn test_many_values() {
    let mut sketch = CpcSketch::new(11).unwrap();
    for i in 0..10000 {
        sketch.update(i);
    }
    assert!(!sketch.is_empty());
    assert_that!(
        sketch.estimate(),
        near(10000.0, RELATIVE_ERROR_FOR_LG_K_11 * 10000.0)
    );
    assert_that!(sketch.estimate(), ge(sketch.lower_bound(NumStdDev::One)));
    assert_that!(sketch.estimate(), le(sketch.upper_bound(NumStdDev::One)));
}

#[test]
fn test_invalid_lg_k_returns_error() {
    for lg_k in [3, 27] {
        let error = CpcSketch::new(lg_k).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    }
}

#[test]
fn update_after_empty_round_trip_matches_direct_updates() {
    // An empty image sets the HIP flag but does not store KxP. Restoring it must still start
    // from k, or the next update divides by zero and the estimate becomes infinite.
    let empty = CpcSketch::new(11).unwrap();
    let bytes = empty.serialize();
    let mut restored = CpcSketch::deserialize(&bytes).unwrap();
    assert!(restored.is_empty());
    assert_eq!(restored.estimate(), 0.0);

    let mut reference = CpcSketch::new(11).unwrap();
    for value in 0..1000 {
        reference.update(value);
        restored.update(value);
    }

    assert_eq!(restored.estimate(), reference.estimate());
    assert!(restored.estimate().is_finite());
    assert_that!(
        restored.estimate(),
        near(1000.0, RELATIVE_ERROR_FOR_LG_K_11 * 1000.0)
    );
    assert_eq!(restored.serialize(), reference.serialize());
}
