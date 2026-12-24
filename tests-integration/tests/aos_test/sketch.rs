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
use datasketches::aos::CompactArrayOfStringsSketch;
use datasketches::aos::MAX_NUM_STRINGS;
use datasketches::common::NumStdDev;
use datasketches::error::ErrorKind;
use tests_integration::MAX_THETA;
use tests_integration::ZERO_HASH_SEED;

use crate::sketch_with_range;

#[test]
fn builder_validates_configuration_at_build() {
    for error in [
        ArrayOfStringsSketchBuilder::default()
            .lg_k(3)
            .build()
            .unwrap_err(),
        ArrayOfStringsSketchBuilder::default()
            .lg_k(27)
            .build()
            .unwrap_err(),
        ArrayOfStringsSketchBuilder::default()
            .sampling_probability(f32::INFINITY)
            .build()
            .unwrap_err(),
        ArrayOfStringsSketchBuilder::default()
            .sampling_probability(-0.1)
            .build()
            .unwrap_err(),
        ArrayOfStringsSketchBuilder::default()
            .seed(ZERO_HASH_SEED)
            .build()
            .unwrap_err(),
    ] {
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    }
    assert_eq!(
        ArrayOfStringsSketchBuilder::default()
            .lg_k(4)
            .build()
            .unwrap()
            .lg_k(),
        4
    );
}

#[test]
fn updates_replace_summaries_and_validate_length_atomically() {
    let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
    sketch.update("shared", ["red", "large"]).unwrap();
    sketch.update("shared", ["blue", "small"]).unwrap();
    sketch.update("other", &["green"][..]).unwrap();

    assert_eq!(sketch.num_retained(), 2);
    assert_eq!(sketch.estimate(), 2.0);
    let mut summaries: Vec<_> = sketch
        .iter()
        .map(|entry| (entry.hash(), entry.summary().values().to_vec()))
        .collect();
    summaries.sort_by(|a, b| a.1[0].cmp(&b.1[0]));
    assert_eq!(
        summaries,
        [
            (
                summaries[0].0,
                vec!["blue".to_string(), "small".to_string()]
            ),
            (summaries[1].0, vec!["green".to_string()]),
        ]
    );

    // Repeating a key with a different summary length overwrites the retained summary in full.
    sketch.update("shared", ["solo"]).unwrap();
    assert_eq!(sketch.num_retained(), 2);
    let shared = sketch
        .iter()
        .find(|entry| entry.summary().values() == ["solo"])
        .unwrap();
    assert!(shared.summary().values().len() == 1);
}

#[test]
fn exceeding_max_num_strings_is_rejected_without_mutation() {
    let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
    sketch.update("first", ["a"]).unwrap();
    let before: Vec<_> = sketch
        .iter()
        .map(|entry| (entry.hash(), entry.summary().values().to_vec()))
        .collect();

    let too_many: Vec<String> = (0..=MAX_NUM_STRINGS).map(|i| i.to_string()).collect();
    let error = sketch.update("new", too_many).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);

    let after: Vec<_> = sketch
        .iter()
        .map(|entry| (entry.hash(), entry.summary().values().to_vec()))
        .collect();
    assert_eq!(after, before);
    assert_eq!(sketch.num_retained(), 1);
}

#[test]
fn exactly_max_num_strings_is_accepted() {
    let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
    let values: Vec<String> = (0..MAX_NUM_STRINGS).map(|i| i.to_string()).collect();
    sketch.update("key", values.clone()).unwrap();
    assert_eq!(sketch.num_retained(), 1);
    let entry = sketch.iter().next().unwrap();
    assert_eq!(entry.summary().values(), &values);
}

#[test]
fn invalid_first_update_leaves_the_sketch_empty() {
    let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
    let too_many: Vec<String> = (0..=MAX_NUM_STRINGS).map(|i| i.to_string()).collect();
    let error = sketch.update("key", too_many).unwrap_err();

    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    assert!(sketch.is_empty());
    assert_eq!(sketch.num_retained(), 0);
    assert_eq!(sketch.theta64(), MAX_THETA);
}

#[test]
fn empty_summary_is_accepted() {
    let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
    sketch.update("key", Vec::<String>::new()).unwrap();
    assert_eq!(sketch.num_retained(), 1);
    let entry = sketch.iter().next().unwrap();
    assert!(entry.summary().is_empty());
    assert_eq!(entry.summary().len(), 0);
}

#[test]
fn trim_reset_and_bounds_follow_tuple_semantics() {
    let mut sketch = ArrayOfStringsSketchBuilder::default()
        .lg_k(4)
        .build()
        .unwrap();
    for key in 0..1_000_u64 {
        sketch.update(key, [key.to_string()]).unwrap();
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
    let sketch = sketch_with_range(0, 1_000);
    for ordered in [false, true] {
        let compact = sketch.compact(ordered);
        assert_eq!(compact.is_ordered(), ordered);
        assert_eq!(compact.num_retained(), sketch.num_retained());
        assert_eq!(compact.theta64(), sketch.theta64());
        assert_eq!(compact.seed_hash(), sketch.seed_hash());
        assert_eq!(compact.estimate(), sketch.estimate());

        let view = compact.as_view();
        assert_eq!(view.num_retained(), compact.num_retained());
        assert_eq!(view.estimate(), compact.estimate());
        let mut expected: Vec<_> = sketch
            .iter()
            .map(|entry| (entry.hash(), entry.summary().values().to_vec()))
            .collect();
        expected.sort_unstable_by_key(|entry| entry.0);
        let mut actual: Vec<_> = view
            .iter()
            .map(|entry| (entry.hash(), entry.summary().values().to_vec()))
            .collect();
        actual.sort_unstable_by_key(|entry| entry.0);
        assert_eq!(actual, expected);
    }
}

#[test]
fn sampled_non_empty_sketch_without_entries_is_not_empty() {
    let screened_key = (0_u64..)
        .find(|key| {
            let mut sketch = ArrayOfStringsSketchBuilder::default()
                .sampling_probability(0.01)
                .build()
                .unwrap();
            sketch.update(*key, ["v"]).unwrap();
            !sketch.is_empty() && sketch.num_retained() == 0
        })
        .unwrap();
    let mut sketch = ArrayOfStringsSketchBuilder::default()
        .sampling_probability(0.01)
        .build()
        .unwrap();
    sketch.update(screened_key, ["v"]).unwrap();

    assert!(!sketch.is_empty());
    assert_eq!(sketch.num_retained(), 0);
    assert!(sketch.is_estimation_mode());
    let compact = sketch.compact(true);
    assert!(!compact.is_empty());
    assert_eq!(compact.num_retained(), 0);
    assert_eq!(compact.theta64(), sketch.theta64());

    let restored = CompactArrayOfStringsSketch::deserialize(&compact.serialize()).unwrap();
    assert!(!restored.is_empty());
    assert_eq!(restored.theta64(), compact.theta64());
    assert_eq!(restored.num_retained(), 0);
}

#[test]
fn string_key_hash_matches_concatenation_with_commas() {
    let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
    // ["a,b"] and ["a", "b"] join to the same string and hash identically.
    sketch.update_with_string_key(["a,b"], ["v1"]).unwrap();
    sketch.update_with_string_key(["a", "b"], ["v2"]).unwrap();
    assert_eq!(sketch.num_retained(), 1);
    assert_eq!(sketch.iter().next().unwrap().summary().values(), &["v2"]);
}

#[test]
fn empty_string_key_is_accepted() {
    let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
    sketch.update_with_string_key([""], ["empty"]).unwrap();
    assert_eq!(sketch.num_retained(), 1);
    assert_eq!(sketch.iter().next().unwrap().summary().values(), &["empty"]);
}

#[test]
fn rebuild_from_compact_preserves_entries() {
    let original = sketch_with_range(0, 100);
    let bytes = original.compact(true).serialize();
    let restored = CompactArrayOfStringsSketch::deserialize(&bytes).unwrap();

    let mut rebuilt = ArrayOfStringsSketchBuilder::default().build().unwrap();
    for entry in restored.iter() {
        rebuilt
            .update(entry.hash(), entry.summary().values().to_vec())
            .unwrap();
    }
    assert_eq!(rebuilt.num_retained(), original.num_retained());
    assert_eq!(rebuilt.estimate(), original.estimate());
}

#[test]
fn different_seeds_keep_keys_separate() {
    let mut a = ArrayOfStringsSketchBuilder::default()
        .seed(1)
        .build()
        .unwrap();
    a.update("shared", ["from-a"]).unwrap();
    let mut b = ArrayOfStringsSketchBuilder::default()
        .seed(2)
        .build()
        .unwrap();
    b.update("shared", ["from-b"]).unwrap();
    assert_ne!(
        a.iter().next().unwrap().hash(),
        b.iter().next().unwrap().hash()
    );
    assert_ne!(a.seed_hash(), b.seed_hash());
}
