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

use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;

use datasketches::aos::ArrayOfStringsPolicy;
use datasketches::aos::ArrayOfStringsSketchBuilder;
use datasketches::aos::ArrayOfStringsSummary;
use datasketches::aos::CompactArrayOfStringsSketch;
use datasketches::aos::MAX_NUM_STRINGS;
use datasketches::common::NumStdDev;
use datasketches::error::ErrorKind;
use datasketches::tuple::TupleSketchBuilder;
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
fn rebuild_from_compact_preserves_entries_and_summaries() {
    let original = sketch_with_range(0, 100);
    let original_compact = original.compact(true);
    let bytes = original_compact.serialize();
    let restored = CompactArrayOfStringsSketch::deserialize(&bytes).unwrap();

    assert_eq!(restored.num_retained(), original_compact.num_retained());
    assert_eq!(restored.estimate(), original_compact.estimate());

    // Verify the restored summaries match the original per retained hash, not just the count.
    let mut expected: std::collections::BTreeMap<_, _> = original_compact
        .iter()
        .map(|entry| (entry.hash(), entry.summary().values().to_vec()))
        .collect();
    let mut actual: std::collections::BTreeMap<_, _> = restored
        .iter()
        .map(|entry| (entry.hash(), entry.summary().values().to_vec()))
        .collect();
    assert_eq!(
        actual.keys().collect::<Vec<_>>(),
        expected.keys().collect::<Vec<_>>()
    );
    for key in actual.keys().cloned().collect::<Vec<_>>() {
        assert_eq!(
            actual.remove(&key).unwrap(),
            expected.remove(&key).unwrap(),
            "hash {key}"
        );
    }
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
/// `num_values`, which the compact sketch no longer exposes because summaries may differ in
/// length across keys.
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

/// Duplicate keys keep only the last summary, and each retained key's summary length is queried
/// per entry rather than inferred from the first entry.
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

#[test]
#[should_panic(expected = "MAX_NUM_STRINGS")]
fn summary_from_panics_above_the_node_limit() {
    let values = (0..128).map(|i| i.to_string()).collect::<Vec<_>>();
    let _ = ArrayOfStringsSummary::from(values);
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

/// The generic Tuple builder path (`TupleSketchBuilder::new(ArrayOfStringsPolicy)`) also enforces
/// the limit: 127 is accepted, and the encoded image round-trips through the compact AOS reader.
#[test]
fn generic_tuple_builder_accepts_127_and_round_trips() {
    let mut sketch = TupleSketchBuilder::new(ArrayOfStringsPolicy)
        .build()
        .unwrap();
    let values: Vec<String> = (0..MAX_NUM_STRINGS).map(|i| i.to_string()).collect();
    sketch.update(7_u64, values.clone());
    assert_eq!(sketch.num_retained(), 1);
    let bytes = sketch.compact(true).serialize();
    let restored = CompactArrayOfStringsSketch::deserialize(&bytes).unwrap();
    assert_eq!(restored.iter().next().unwrap().summary().values(), &values);
}

/// A rejected update on the generic `TupleSketch<ArrayOfStringsPolicy>` path panics before the
/// sketch hashes, screens, or modifies any state, so the first illegal update on an empty sketch
/// leaves every observable field unchanged.
#[test]
fn generic_tuple_path_rejects_first_illegal_update_atomically() {
    let mut sketch = TupleSketchBuilder::new(ArrayOfStringsPolicy)
        .build()
        .unwrap();
    let values: Vec<String> = (0..128).map(|i| i.to_string()).collect();
    let result = catch_unwind(AssertUnwindSafe(|| {
        sketch.update(2_u64, values);
    }));
    assert!(result.is_err(), "update should panic on >127 strings");
    assert!(sketch.is_empty(), "is_empty must remain true after a panic");
    assert_eq!(sketch.num_retained(), 0, "no entry may be retained");
    assert_eq!(sketch.theta64(), MAX_THETA, "theta must remain MAX_THETA");
    assert_eq!(sketch.estimate(), 0.0, "estimate must remain 0.0");
}

/// A rejected update for an already-present key also leaves the retained summary unchanged.
#[test]
fn generic_tuple_path_rejects_illegal_update_for_existing_key_atomically() {
    let mut sketch = TupleSketchBuilder::new(ArrayOfStringsPolicy)
        .build()
        .unwrap();
    let kept: Vec<String> = vec!["keep".to_string()];
    sketch.update(1_u64, kept.clone());
    assert_eq!(sketch.num_retained(), 1);
    let before_summary = sketch.iter().next().unwrap().summary().values().to_vec();
    let too_many: Vec<String> = (0..256).map(|i| i.to_string()).collect();
    let result = catch_unwind(AssertUnwindSafe(|| {
        sketch.update(1_u64, too_many);
    }));
    assert!(result.is_err(), "update should panic on >127 strings");
    assert!(
        !sketch.is_empty(),
        "sketch stays non-empty after a panic on an existing key"
    );
    assert_eq!(sketch.num_retained(), 1, "retained count must not change");
    assert_eq!(
        sketch.iter().next().unwrap().summary().values(),
        &kept,
        "existing summary must be unchanged"
    );
    assert_eq!(
        sketch.iter().next().unwrap().summary().values(),
        before_summary.as_slice(),
        "existing summary must be unchanged"
    );
}

/// A rejected update whose key hash is screened out by theta (hash == 0 or hash >= theta) still
/// panics before any state mutation, so it does not silently mark the sketch non-empty.
///
/// For the `hash >= theta` case the key is proven screened first: a legal update of the same key
/// on a fresh sampling sketch adds no entry. Then, on a *fresh* sampling sketch, the illegal
/// update of that same screened key panics during validation (before hashing, theta screening,
/// or flipping `is_empty`), so the sketch stays empty.
#[test]
fn generic_tuple_path_rejects_illegal_screened_update_atomically() {
    // hash >= theta: build a sketch with sampling so theta is tiny, then prove the key is
    // screened by a legal update that retains nothing (it still flips is_empty, matching Java).
    let screened_key = u64::MAX;
    let mut probe = TupleSketchBuilder::new(ArrayOfStringsPolicy)
        .sampling_probability(1e-12)
        .build()
        .unwrap();
    probe.update(screened_key, vec!["legal".to_string()]);
    assert_eq!(
        probe.num_retained(),
        0,
        "screened_key must hash to a value >= the sampling theta"
    );

    // On a fresh sampling sketch the illegal update of the screened key must panic before
    // validation, hashing, theta screening, or the is_empty flip, leaving the sketch empty.
    let mut sampled = TupleSketchBuilder::new(ArrayOfStringsPolicy)
        .sampling_probability(1e-12)
        .build()
        .unwrap();
    let too_many: Vec<String> = (0..128).map(|i| i.to_string()).collect();
    let result = catch_unwind(AssertUnwindSafe(|| {
        sampled.update(screened_key, too_many);
    }));
    assert!(
        result.is_err(),
        "screened (hash >= theta) illegal update must still panic"
    );
    assert!(
        sampled.is_empty(),
        "is_empty must remain true after a screened illegal update panics before state mutation"
    );
    assert_eq!(
        sampled.num_retained(),
        0,
        "a screened illegal update must not retain an entry"
    );
    assert_eq!(
        sampled.estimate(),
        0.0,
        "estimate must remain 0.0 after a screened illegal update"
    );

    // hash == 0: the `hash == 0` fast path in `probe_slot` is exercised for keys whose 63-bit hash
    // is exactly zero. Such keys are astronomically rare and not reachable via a public integer
    // key, so this case is covered by the unit-level screening invariants instead. Here we assert
    // the weaker but still important contract: a zero-valued integer key is *not* screened (it
    // hashes to a nonzero value), so an illegal update of it panics via validation without being
    // mistaken for a silent no-op.
    let mut sketch = TupleSketchBuilder::new(ArrayOfStringsPolicy)
        .build()
        .unwrap();
    let result = catch_unwind(AssertUnwindSafe(|| {
        sketch.update(0_u64, (0..128).map(|i| i.to_string()).collect::<Vec<_>>());
    }));
    assert!(result.is_err(), "illegal update of key 0 must panic");
    assert!(sketch.is_empty(), "is_empty must remain true after a panic");
    assert_eq!(sketch.num_retained(), 0);
}

/// The generic path still panics for a plain illegal update (regression guard for the panic
/// contract), mirroring the prior `should_panic` tests via `catch_unwind`.
#[test]
fn generic_tuple_path_panics_for_illegal_updates() {
    for count in [128_usize, 256] {
        let mut sketch = TupleSketchBuilder::new(ArrayOfStringsPolicy)
            .build()
            .unwrap();
        let values: Vec<String> = (0..count).map(|i| i.to_string()).collect();
        let result = catch_unwind(AssertUnwindSafe(|| {
            sketch.update(1_u64, values);
        }));
        assert!(result.is_err(), "count {count} should panic");
    }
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
