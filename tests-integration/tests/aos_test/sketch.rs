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
use datasketches::aos::ArrayOfStringsSummary;
use datasketches::aos::CompactArrayOfStringsSketch;
use datasketches::aos::MAX_NUM_STRINGS;
use datasketches::common::NumStdDev;
use datasketches::error::ErrorKind;
use datasketches::tuple::TupleSketchBuilder;
use tests_integration::MAX_THETA;
use tests_integration::ZERO_HASH_SEED;
use tests_integration::aos_entries;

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
fn updates_replace_summaries_for_the_same_key() {
    let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
    sketch.update("shared", ["red", "large"]).unwrap();
    let shared_hash = sketch.iter().next().unwrap().hash();
    sketch.update("shared", ["blue", "small"]).unwrap();
    sketch.update("other", &["green"][..]).unwrap();

    assert_eq!(sketch.num_retained(), 2);
    assert_eq!(sketch.estimate(), 2.0);
    for entry in sketch.iter() {
        if entry.hash() == shared_hash {
            assert_eq!(entry.summary().values(), ["blue", "small"]);
        } else {
            assert_eq!(entry.summary().values(), ["green"]);
        }
    }

    sketch.update("shared", ["solo"]).unwrap();
    assert_eq!(sketch.num_retained(), 2);
    let shared = sketch
        .iter()
        .find(|entry| entry.hash() == shared_hash)
        .unwrap();
    assert_eq!(shared.summary().values(), ["solo"]);
}

#[test]
fn exceeding_max_num_strings_is_rejected_without_mutation() {
    let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
    sketch.update("first", ["a"]).unwrap();
    let before = sketch.compact(true);

    let too_many: Vec<String> = (0..=MAX_NUM_STRINGS).map(|i| i.to_string()).collect();
    for key in ["new", "first"] {
        let error = sketch.update(key, &too_many).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    }

    assert_eq!(aos_entries(sketch.iter()), aos_entries(before.iter()));
    assert_eq!(sketch.num_retained(), 1);
}

#[test]
fn exactly_max_num_strings_is_accepted() {
    let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
    let values: Vec<String> = (0..MAX_NUM_STRINGS).map(|i| i.to_string()).collect();
    sketch.update("key", &values).unwrap();
    assert_eq!(sketch.num_retained(), 1);
    let entry = sketch.iter().next().unwrap();
    assert_eq!(entry.summary().values(), &values);
}

#[test]
fn invalid_first_update_leaves_the_sketch_empty() {
    let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
    let too_many: Vec<String> = (0..=MAX_NUM_STRINGS).map(|i| i.to_string()).collect();
    let error = sketch.update("key", &too_many).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    let key = std::iter::once_with(|| -> &'static str {
        panic!("invalid summaries must be rejected before hashing")
    });
    let error = sketch.update_with_string_key(key, too_many).unwrap_err();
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
        assert_eq!(aos_entries(view.iter()), aos_entries(sketch.iter()));
    }
}

#[test]
fn filter_preserves_entries_and_sampling_metadata() {
    for (lg_k, num_updates, estimation_mode) in [(12, 20, false), (5, 5_000, true)] {
        let mut sketch = ArrayOfStringsSketchBuilder::default()
            .lg_k(lg_k)
            .seed(42)
            .build()
            .unwrap();
        let empty = sketch.as_view().filter(|_| panic!("no summaries"), false);
        assert!(empty.is_empty());
        assert_eq!(empty.seed_hash(), sketch.seed_hash());
        for key in 0u64..num_updates {
            let group = if key % 2 == 0 { "even" } else { "odd" };
            sketch
                .update(key, [group.to_owned(), key.to_string()])
                .unwrap();
        }
        assert_eq!(sketch.is_estimation_mode(), estimation_mode);

        let source_entries = aos_entries(sketch.iter());
        let expected: Vec<_> = source_entries
            .iter()
            .copied()
            .filter(|&(_, values)| values[0] == "even")
            .collect();
        assert!(!expected.is_empty() && expected.len() < source_entries.len());
        let ordered = sketch.compact(true);
        for (view, request_order) in [(sketch.as_view(), true), (ordered.as_view(), false)] {
            let std_dev = NumStdDev::One;
            assert_eq!(view.lower_bound(std_dev), sketch.lower_bound(std_dev));
            assert_eq!(view.upper_bound(std_dev), sketch.upper_bound(std_dev));

            let selected = view.filter(|summary| summary.values()[0] == "even", request_order);
            assert_eq!(
                selected
                    .iter()
                    .map(|entry| (entry.hash(), entry.summary().values()))
                    .collect::<Vec<_>>(),
                expected
            );
            assert!(selected.is_ordered());
            assert_eq!(selected.theta64(), view.theta64());
            assert_eq!(selected.seed_hash(), view.seed_hash());

            let rejected = view.filter(|_| false, request_order);
            assert_eq!(rejected.num_retained(), 0);
            assert_eq!(rejected.theta64(), view.theta64());
            assert_eq!(rejected.seed_hash(), view.seed_hash());
            assert_eq!(rejected.is_empty(), !estimation_mode);
            assert_eq!(rejected.is_estimation_mode(), estimation_mode);
            assert_eq!(rejected.lower_bound(std_dev), 0.0);
            assert_eq!(rejected.upper_bound(std_dev) > 0.0, estimation_mode);
        }
        assert_eq!(aos_entries(sketch.iter()), source_entries);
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
    let invalid = std::iter::repeat_n("too many", MAX_NUM_STRINGS + 1);
    assert_eq!(
        sketch.update(screened_key, invalid).unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
    assert!(sketch.is_empty());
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
fn rebuild_from_compact_preserves_entries_and_summaries() {
    let original = sketch_with_range(0, 100);
    let original_compact = original.compact(true);
    let bytes = original_compact.serialize();
    let restored = CompactArrayOfStringsSketch::deserialize(&bytes).unwrap();

    assert_eq!(restored.num_retained(), original_compact.num_retained());
    assert_eq!(restored.estimate(), original_compact.estimate());
    assert_eq!(
        aos_entries(restored.iter()),
        aos_entries(original_compact.iter())
    );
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

/// Variable-length summaries are observable per entry rather than through a single sketch-wide
/// `num_values`, which the compact sketch no longer exposes because summaries may differ in length
/// across keys.
#[test]
fn variable_length_summaries_are_queryable_per_entry() {
    let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
    sketch.update("one", ["a"]).unwrap();
    sketch.update("two", ["b", "c"]).unwrap();
    sketch.update("three", ["d", "e", "f"]).unwrap();

    let compact = sketch.compact(true);
    let lengths: std::collections::BTreeMap<usize, usize> = compact
        .iter()
        .map(|entry| entry.summary().len())
        .fold(std::collections::BTreeMap::new(), |mut acc, len| {
            *acc.entry(len).or_default() += 1;
            acc
        });
    assert_eq!(
        lengths,
        [(1_usize, 1_usize), (2, 1), (3, 1)].into_iter().collect()
    );
}

/// Duplicate keys keep only the last summary, and each retained key's summary length is queried per
/// entry rather than inferred from the first entry.
#[test]
fn duplicate_keys_replace_summary_and_per_entry_lengths_differ() {
    let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
    sketch.update("dup", ["first", "second", "third"]).unwrap();
    sketch.update("dup", ["only"]).unwrap();
    sketch.update("other", ["x", "y"]).unwrap();

    let compact = sketch.compact(true);
    let by_hash: std::collections::BTreeMap<u64, usize> = compact
        .iter()
        .map(|entry| (entry.hash(), entry.summary().len()))
        .collect();
    assert_eq!(by_hash.len(), 2);
    assert!(by_hash.values().any(|&len| len == 1));
    assert!(by_hash.values().any(|&len| len == 2));
}

#[test]
fn summary_new_enforces_the_node_limit_atomically() {
    let ok_127 =
        ArrayOfStringsSummary::new((0..127).map(|i| i.to_string()).collect::<Vec<_>>()).unwrap();
    assert_eq!(ok_127.len(), 127);

    for count in [128_usize, 255, 256] {
        let values = (0..count).map(|i| i.to_string()).collect::<Vec<_>>();
        let error = ArrayOfStringsSummary::new(values).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    }
}

/// The public `ArrayOfStringsSketch` wrapper returns `InvalidArgument` and leaves the sketch
/// unchanged at and above the node limit boundary.
#[test]
fn wrapper_update_rejects_128_255_256_without_mutation() {
    for count in [128_usize, 255, 256] {
        let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
        sketch.update("keep", ["v"]).unwrap();
        let before = sketch.num_retained();
        let values = (0..count).map(|i| i.to_string()).collect::<Vec<_>>();
        let error = sketch.update("new", values).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument, "count {count}");
        assert_eq!(sketch.num_retained(), before, "count {count}");
    }
}

/// `MAX_NUM_STRINGS` (127) is accepted and survives a serialize/round-trip.
#[test]
fn wrapper_update_accepts_exactly_127() {
    let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
    let values: Vec<String> = (0..MAX_NUM_STRINGS).map(|i| i.to_string()).collect();
    sketch.update("key", values.clone()).unwrap();
    assert_eq!(sketch.num_retained(), 1);
    let entry = sketch.iter().next().unwrap();
    assert_eq!(entry.summary().values(), &values);
    let bytes = sketch.compact(true).serialize();
    let restored = CompactArrayOfStringsSketch::deserialize(&bytes).unwrap();
    assert_eq!(restored.iter().next().unwrap().summary().values(), &values);
}

#[test]
fn generic_tuple_builder_accepts_127_and_round_trips() {
    let mut sketch = TupleSketchBuilder::default()
        .build_with(ArrayOfStringsSummary::default, |existing, incoming| {
            *existing = incoming
        })
        .unwrap();
    let values: Vec<String> = (0..MAX_NUM_STRINGS).map(|i| i.to_string()).collect();
    sketch.update(7_u64, ArrayOfStringsSummary::new(values.clone()).unwrap());
    let bytes = sketch.compact(true).serialize();
    let restored = CompactArrayOfStringsSketch::deserialize(&bytes).unwrap();
    assert_eq!(restored.iter().next().unwrap().summary().values(), &values);
}

#[test]
fn estimated_size_counts_variable_length_string_heap() {
    let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
    let empty_size = sketch.estimated_size();

    sketch.update("short", ["a"]).unwrap();
    let one_short = sketch.estimated_size();
    assert!(one_short > empty_size);

    // A much longer summary must report a larger estimate, proving the per-string heap is counted.
    let long: Vec<String> = (0..50).map(|i| "x".repeat(1000) + &i.to_string()).collect();
    let mut with_long = ArrayOfStringsSketchBuilder::default().build().unwrap();
    with_long.update("long", long).unwrap();
    assert!(with_long.estimated_size() > one_short + 49_000);

    // The compact, union, and intersection variants also account for summary heap.
    let compact = with_long.compact(true);
    assert!(compact.estimated_size() > one_short);
    assert!(compact.estimated_size() < with_long.estimated_size());

    let mut union = datasketches::aos::ArrayOfStringsUnionBuilder::default()
        .build()
        .unwrap();
    union.update(&with_long).unwrap();
    assert!(union.estimated_size() > one_short);

    let mut intersection = datasketches::aos::ArrayOfStringsIntersection::default();
    intersection.update(&with_long).unwrap();
    assert!(intersection.estimated_size() > one_short);
}
