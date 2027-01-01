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

use datasketches::aod::ArrayOfNumbersSketchBuilder;
use datasketches::aod::CompactArrayOfNumbersSketch;
use datasketches::common::NumStdDev;
use datasketches::error::ErrorKind;
use tests_integration::MAX_THETA;
use tests_integration::ZERO_HASH_SEED;
use tests_integration::aod_entries;

use crate::sketch_with_range;

#[test]
fn builder_validates_configuration_at_build() {
    for error in [
        ArrayOfNumbersSketchBuilder::default()
            .num_values(0)
            .build::<f64>()
            .unwrap_err(),
        ArrayOfNumbersSketchBuilder::default()
            .lg_k(3)
            .build::<f64>()
            .unwrap_err(),
        ArrayOfNumbersSketchBuilder::default()
            .sampling_probability(f32::INFINITY)
            .build::<f64>()
            .unwrap_err(),
        ArrayOfNumbersSketchBuilder::default()
            .seed(ZERO_HASH_SEED)
            .build::<f64>()
            .unwrap_err(),
    ] {
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    }
    assert_eq!(
        ArrayOfNumbersSketchBuilder::default()
            .lg_k(4)
            .build::<f64>()
            .unwrap()
            .lg_k(),
        4
    );
}

#[test]
fn updates_accumulate_values_and_validate_length_atomically() {
    let mut sketch = ArrayOfNumbersSketchBuilder::default()
        .num_values(2)
        .build::<f64>()
        .unwrap();
    sketch.update("shared", [1.0, 2.0]).unwrap();
    sketch.update("shared", vec![3.0, 4.0]).unwrap();
    sketch.update("other", &[5.0, 6.0][..]).unwrap();

    assert_eq!(sketch.num_values(), 2);
    assert_eq!(sketch.num_retained(), 2);
    assert_eq!(sketch.estimate(), 2.0);
    let mut values: Vec<_> = sketch.iter().map(|entry| entry.values()).collect();
    values.sort_by(|a, b| a[0].total_cmp(&b[0]));
    assert_eq!(values, [[4.0, 6.0], [5.0, 6.0]]);

    let before = sketch.compact(true);
    let error = sketch.update("new", [1.0]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    assert!(error.message().contains("expected 2, got 1"));
    assert_eq!(sketch.num_retained(), 2);
    assert_eq!(aod_entries(sketch.iter()), aod_entries(before.iter()));

    let mut f32_sketch = ArrayOfNumbersSketchBuilder::default()
        .num_values(2)
        .build::<f32>()
        .unwrap();
    f32_sketch.update("shared", [1.0, 2.0]).unwrap();
    f32_sketch.update("shared", [3.0, 4.0]).unwrap();
    f32_sketch.update("other", [5.0, 6.0]).unwrap();
    assert_eq!(f32_sketch.num_retained(), 2);
    assert_eq!(f32_sketch.estimate(), 2.0);
    assert!(f32_sketch.iter().any(|entry| entry.values() == [4.0, 6.0]));
}

#[test]
fn invalid_first_update_leaves_the_sketch_empty() {
    let mut sketch = ArrayOfNumbersSketchBuilder::default()
        .num_values(2)
        .build::<f64>()
        .unwrap();
    let error = sketch.update("key", [1.0]).unwrap_err();

    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    assert!(sketch.is_empty());
    assert_eq!(sketch.num_retained(), 0);
    assert_eq!(sketch.theta64(), MAX_THETA);
}

#[test]
fn trim_reset_and_bounds_follow_tuple_semantics() {
    let mut sketch = ArrayOfNumbersSketchBuilder::default()
        .lg_k(4)
        .build::<f64>()
        .unwrap();
    for key in 0..1_000 {
        sketch.update(key, [key as f64]).unwrap();
    }

    assert!(sketch.is_estimation_mode());
    assert!(sketch.lower_bound(NumStdDev::Three) <= sketch.estimate());
    assert!(sketch.upper_bound(NumStdDev::Three) >= sketch.estimate());
    sketch.trim();
    assert_eq!(sketch.num_retained(), 16);

    sketch.reset();
    assert!(sketch.is_empty());
    assert_eq!(sketch.estimate(), 0.0);
    assert_eq!(sketch.theta64(), MAX_THETA);
    assert!(!sketch.is_estimation_mode());
}

#[test]
fn compact_and_view_preserve_entries_and_state() {
    let sketch = sketch_with_range(0, 1_000, 3);
    for ordered in [false, true] {
        let compact = sketch.compact(ordered);
        assert_eq!(compact.is_ordered(), ordered);
        assert_eq!(compact.num_values(), 3);
        assert_eq!(compact.num_retained(), sketch.num_retained());
        assert_eq!(compact.theta64(), sketch.theta64());
        assert_eq!(compact.seed_hash(), sketch.seed_hash());
        assert_eq!(compact.estimate(), sketch.estimate());

        let view = compact.as_view();
        assert_eq!(view.num_values(), 3);
        assert_eq!(view.num_retained(), compact.num_retained());
        assert_eq!(view.estimate(), compact.estimate());
        assert_eq!(aod_entries(view.iter()), aod_entries(sketch.iter()));
    }
}

#[test]
fn filter_preserves_entries_and_sampling_metadata() {
    for (lg_k, num_updates, estimation_mode) in [(12, 20, false), (5, 5_000, true)] {
        let mut sketch = ArrayOfNumbersSketchBuilder::default()
            .lg_k(lg_k)
            .seed(42)
            .num_values(2)
            .build::<f64>()
            .unwrap();
        let empty = sketch.as_view().filter(|_| panic!("no values"), false);
        assert!(empty.is_empty());
        assert_eq!(empty.seed_hash(), sketch.seed_hash());
        assert_eq!(empty.num_values(), sketch.num_values());
        for key in 0u64..num_updates {
            sketch.update(key, [key as f64, (key % 2) as f64]).unwrap();
        }
        assert_eq!(sketch.is_estimation_mode(), estimation_mode);

        let source_entries = aod_entries(sketch.iter());
        let expected: Vec<_> = source_entries
            .iter()
            .copied()
            .filter(|&(_, values)| values[1] == 0.0)
            .collect();
        assert!(!expected.is_empty() && expected.len() < source_entries.len());
        let ordered = sketch.compact(true);
        for (view, request_order) in [(sketch.as_view(), true), (ordered.as_view(), false)] {
            let std_dev = NumStdDev::One;
            assert_eq!(view.lower_bound(std_dev), sketch.lower_bound(std_dev));
            assert_eq!(view.upper_bound(std_dev), sketch.upper_bound(std_dev));

            let selected = view.filter(|values| values[1] == 0.0, request_order);
            assert_eq!(
                selected
                    .iter()
                    .map(|entry| (entry.hash(), entry.values()))
                    .collect::<Vec<_>>(),
                expected
            );
            assert!(selected.is_ordered());
            assert_eq!(selected.theta64(), view.theta64());
            assert_eq!(selected.seed_hash(), view.seed_hash());
            assert_eq!(selected.num_values(), view.num_values());

            let rejected = view.filter(|_| false, request_order);
            assert_eq!(rejected.num_retained(), 0);
            assert_eq!(rejected.theta64(), view.theta64());
            assert_eq!(rejected.seed_hash(), view.seed_hash());
            assert_eq!(rejected.num_values(), view.num_values());
            assert_eq!(rejected.is_empty(), !estimation_mode);
            assert_eq!(rejected.is_estimation_mode(), estimation_mode);
            assert_eq!(rejected.lower_bound(std_dev), 0.0);
            assert_eq!(rejected.upper_bound(std_dev) > 0.0, estimation_mode);
        }
        assert_eq!(aod_entries(sketch.iter()), source_entries);
    }
}

#[test]
fn sampled_non_empty_sketch_without_entries_is_not_empty() {
    let screened_key = (0_u64..)
        .find(|key| {
            let mut sketch = ArrayOfNumbersSketchBuilder::default()
                .sampling_probability(0.01)
                .build::<f64>()
                .unwrap();
            sketch.update(*key, [1.0]).unwrap();
            !sketch.is_empty() && sketch.num_retained() == 0
        })
        .unwrap();
    let mut sketch = ArrayOfNumbersSketchBuilder::default()
        .sampling_probability(0.01)
        .build::<f64>()
        .unwrap();
    sketch.update(screened_key, [1.0]).unwrap();

    assert!(!sketch.is_empty());
    assert_eq!(sketch.num_retained(), 0);
    assert!(sketch.is_estimation_mode());
    let compact = sketch.compact(true);
    assert!(!compact.is_empty());
    assert_eq!(compact.num_retained(), 0);
    assert_eq!(compact.theta64(), sketch.theta64());

    let restored = CompactArrayOfNumbersSketch::<f64>::deserialize(&compact.serialize()).unwrap();
    assert!(!restored.is_empty());
    assert_eq!(restored.theta64(), compact.theta64());
    assert_eq!(restored.num_retained(), 0);
}
