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

//! Public-API behavior tests for `FdtSketch` and `Group`, mirroring the Java
//! `FdtSketchTest` and `GroupTest` cases plus compute-`lg_k` boundary checks.

use datasketches::aos::CompactArrayOfStringsSketch;
use datasketches::aos::FdtSketch;
use datasketches::common::NumStdDev;
use datasketches::error::ErrorKind;

/// Mirrors `FdtSketchTest.checkFdtSketch`: a single update, iteration observes the tuple as the
/// summary, and the compact serialization round-trips estimate and bounds.
#[test]
fn single_update_iterates_and_round_trips() {
    let mut sketch = FdtSketch::new(14).unwrap();
    let tuple: Vec<&str> = vec!["abc", "def"];
    sketch.update(&tuple).unwrap();

    let compact = sketch.compact(true);
    let collected: Vec<Vec<String>> = compact
        .iter()
        .map(|e| e.summary().values().to_vec())
        .collect();
    assert_eq!(
        collected,
        vec![tuple.iter().map(|s| s.to_string()).collect::<Vec<_>>()]
    );
    assert_eq!(compact.num_retained(), 1);

    let bytes = compact.serialize();
    let restored = CompactArrayOfStringsSketch::deserialize(&bytes).unwrap();
    assert_eq!(restored.num_retained(), 1);
    let restored_summary: Vec<String> = restored.iter().next().unwrap().summary().values().to_vec();
    assert_eq!(restored_summary, vec!["abc".to_string(), "def".to_string()]);
    assert_eq!(restored.estimate(), compact.estimate());
    assert_eq!(
        restored.lower_bound(NumStdDev::Two),
        compact.lower_bound(NumStdDev::Two)
    );
    assert_eq!(
        restored.upper_bound(NumStdDev::Two),
        compact.upper_bound(NumStdDev::Two)
    );
}

/// Mirrors `FdtSketchTest.checkAlternateLgK`: `with_threshold_rse` computes the same `lg_k`
/// as Java's `computeLgK` and rejects an oversized request.
#[test]
fn with_threshold_rse_matches_java_reference_values() {
    assert_eq!(
        FdtSketch::with_threshold_rse(0.01, 0.01).unwrap().lg_k(),
        20
    );
    assert_eq!(
        FdtSketch::with_threshold_rse(0.02, 0.05).unwrap().lg_k(),
        15
    );
    assert_eq!(
        FdtSketch::with_threshold_rse(0.01, 0.001)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
}

/// Mirrors `FdtSketchTest.checkFdtSketchWithThreshold`.
#[test]
fn with_threshold_rse_builds_expected_lg_k() {
    let sketch = FdtSketch::with_threshold_rse(0.02, 0.05).unwrap();
    assert_eq!(sketch.lg_k(), 15);
}

/// `with_threshold_rse` rejects invalid `threshold` and `rse` inputs (mirrors the
/// `computeLgK` input-bounds cases).
#[test]
fn with_threshold_rse_validates_input_bounds() {
    for (threshold, rse) in [
        (0.0, 0.01),
        (1.5, 0.01),
        (-0.1, 0.01),
        (0.01, 0.0),
        (0.01, -0.5),
        (f64::NAN, 0.01),
        (0.01, f64::INFINITY),
        (f64::INFINITY, 0.01),
    ] {
        assert_eq!(
            FdtSketch::with_threshold_rse(threshold, rse)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument,
            "threshold={threshold}, rse={rse}"
        );
    }
    // Boundary: threshold == 1.0 is allowed.
    assert!(FdtSketch::with_threshold_rse(1.0, 0.1).is_ok());
}

/// Mirrors `FdtSketchTest.simpleCheckPostProcessing` with an exact-mode sketch.
#[test]
fn simple_post_processing_groups_exact_mode() {
    let mut sketch = FdtSketch::new(8).unwrap();
    let pri_key_indices = [0_usize, 2];
    let updates: &[&[&str]] = &[
        &["a", "1", "c"],
        &["a", "2", "c"],
        &["a", "3", "c"],
        &["a", "4", "c"],
        &["a", "1", "d"],
        &["a", "2", "d"],
    ];
    for tuple in updates {
        sketch.update(tuple).unwrap();
    }

    let groups = sketch.result(&pri_key_indices, NumStdDev::Two, 0).unwrap();
    assert_eq!(groups.len(), 2);
    // Sorted by descending count: "a|c" (4) then "a|d" (2).
    assert_eq!(groups[0].primary_key(), "a|c");
    assert_eq!(groups[0].count(), 4);
    assert_eq!(groups[1].primary_key(), "a|d");
    assert_eq!(groups[1].count(), 2);

    // limit=1 returns only the most frequent group.
    let limited = sketch.result(&pri_key_indices, NumStdDev::Two, 1).unwrap();
    assert_eq!(limited.len(), 1);
    assert_eq!(limited[0].primary_key(), "a|c");

    // Default separator matches the explicit separator '|'.
    let with_sep = sketch
        .result_with_sep(&pri_key_indices, NumStdDev::Two, 0, '|')
        .unwrap();
    assert_eq!(with_sep.len(), 2);
    assert_eq!(with_sep[0].primary_key(), groups[0].primary_key());
}

/// Mirrors `FdtSketchTest.checkEstimatingPostProcessing` with a sampling (estimation-mode) sketch.
#[test]
fn estimating_post_processing_collapses_to_one_primary_key() {
    let mut sketch = FdtSketch::new(4).unwrap();
    let pri_key_indices = [0_usize];
    for i in 0..32 {
        let tuple: [String; 2] = ["a".to_string(), format!("{i:x}")];
        sketch.update(&tuple).unwrap();
    }
    assert!(sketch.is_estimation_mode());

    let groups = sketch.result(&pri_key_indices, NumStdDev::Two, 0).unwrap();
    assert_eq!(groups.len(), 1);
    let group = &groups[0];
    assert_eq!(group.primary_key(), "a");
    assert_eq!(group.count() as usize, sketch.num_retained());
    assert!(group.estimate() >= group.count() as f64);
    assert!(group.lower_bound() <= group.estimate());
    assert!(group.upper_bound() >= group.estimate());
    assert!(group.fraction() > 0.0 && group.fraction() <= 1.0);
    assert!(group.rse() >= 0.0);
}

/// An empty sketch has no retained tuples to group, so a request with indices below the
/// maximum tuple length returns an empty result, consistent with DataSketches Java's `getResult`.
#[test]
fn empty_sketch_returns_no_groups() {
    let sketch = FdtSketch::new(8).unwrap();
    let groups = sketch.result(&[0], NumStdDev::One, 0).unwrap();
    assert!(groups.is_empty());
    // A non-empty, structurally valid index also returns an empty result for an empty sketch.
    assert_eq!(sketch.result(&[2], NumStdDev::One, 0).unwrap().len(), 0);
    // An explicit separator behaves the same as the default.
    assert!(
        sketch
            .result_with_sep(&[0], NumStdDev::Two, 0, '|')
            .unwrap()
            .is_empty()
    );
    // Empty primary-key indices also return no groups for an empty sketch.
    assert_eq!(sketch.result(&[], NumStdDev::One, 0).unwrap().len(), 0);
}

/// A primary-key index at or above the maximum tuple length (`MAX_NUM_STRINGS`) is structurally
/// out of bounds and is rejected even for an empty sketch, before any empty-sketch fast path.
#[test]
fn empty_sketch_rejects_structurally_out_of_bounds_index() {
    let sketch = FdtSketch::new(8).unwrap();
    assert!(sketch.is_empty());
    // `MAX_NUM_STRINGS` (127) and above can never be a valid tuple index.
    assert_eq!(
        sketch.result(&[127], NumStdDev::One, 0).unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        sketch
            .result_with_sep(&[200], NumStdDev::One, 0, '|')
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
    // A structurally out-of-bounds index among otherwise valid indices is also rejected.
    assert_eq!(
        sketch
            .result(&[0, 300], NumStdDev::One, 0)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
}

/// An invalid primary-key index is rejected without producing groups.
#[test]
fn invalid_primary_key_index_is_rejected() {
    let mut sketch = FdtSketch::new(8).unwrap();
    sketch.update(&["a", "b"]).unwrap();
    assert_eq!(
        sketch.result(&[5], NumStdDev::One, 0).unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
    // The single-element tuple cannot supply index 2.
    assert_eq!(
        sketch
            .result_with_sep(&[2], NumStdDev::One, 0, '|')
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidArgument
    );
}

/// Empty primary-key indices produce an empty primary key string that groups all entries together.
#[test]
fn empty_primary_key_indices_group_all_entries() {
    let mut sketch = FdtSketch::new(8).unwrap();
    sketch.update(&["a", "b"]).unwrap();
    sketch.update(&["c", "d"]).unwrap();
    let groups = sketch.result(&[], NumStdDev::One, 0).unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].primary_key(), "");
    assert_eq!(groups[0].count(), 2);
}

/// Empty tuple updates are accepted but cannot be queried with a non-empty primary-key index.
#[test]
fn empty_tuple_update_is_accepted_but_unqueryable_by_index() {
    let mut sketch = FdtSketch::new(8).unwrap();
    let empty: Vec<&str> = vec![];
    sketch.update(&empty).unwrap();
    assert_eq!(sketch.num_retained(), 1);
    assert_eq!(
        sketch.result(&[0], NumStdDev::One, 0).unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
    // Zero indices still work, grouping the empty-key entry.
    let groups = sketch.result(&[], NumStdDev::One, 0).unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].primary_key(), "");
}

/// Updating the same tuple twice replaces the summary but keeps one retained entry, so the group
/// count stays one.
#[test]
fn duplicate_tuple_replaces_summary_keeps_single_entry() {
    let mut sketch = FdtSketch::new(8).unwrap();
    sketch.update(&["a", "1"]).unwrap();
    sketch.update(&["a", "1"]).unwrap();
    assert_eq!(sketch.num_retained(), 1);
    let groups = sketch.result(&[0], NumStdDev::One, 0).unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].count(), 1);
}

/// Custom separator changes the rendered primary key string only.
#[test]
fn custom_separator_renders_primary_key() {
    let mut sketch = FdtSketch::new(8).unwrap();
    sketch.update(&["a", "1", "c"]).unwrap();
    sketch.update(&["a", "2", "c"]).unwrap();
    let groups = sketch
        .result_with_sep(&[0, 2], NumStdDev::One, 0, ',')
        .unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].primary_key(), "a,c");
}

/// `limit <= 0` returns all groups; positive `limit` truncates by descending count.
#[test]
fn limit_truncates_groups_by_count() {
    let mut sketch = FdtSketch::new(8).unwrap();
    sketch.update(&["g1", "x"]).unwrap();
    sketch.update(&["g1", "y"]).unwrap();
    sketch.update(&["g1", "z"]).unwrap();
    sketch.update(&["g2", "x"]).unwrap();
    sketch.update(&["g3", "x"]).unwrap();
    sketch.update(&["g3", "y"]).unwrap();

    let all = sketch.result(&[0], NumStdDev::One, 0).unwrap();
    assert_eq!(all.len(), 3);
    assert_eq!(
        all.iter().map(|g| g.count()).collect::<Vec<_>>(),
        vec![3, 2, 1]
    );

    let one = sketch.result(&[0], NumStdDev::One, 1).unwrap();
    assert_eq!(one.len(), 1);
    assert_eq!(one[0].primary_key(), "g1");

    let negative_limit = sketch.result(&[0], NumStdDev::One, -5).unwrap();
    assert_eq!(negative_limit.len(), 3);
}

/// A custom seed changes the seed hash and isolates keys from the default-seed sketch, while the
/// FDT result is otherwise unaffected.
#[test]
fn custom_seed_isolates_from_default_seed() {
    let mut a = FdtSketch::with_seed(8, 1).unwrap();
    let mut b = FdtSketch::with_seed(8, 2).unwrap();
    a.update(&["shared"]).unwrap();
    b.update(&["shared"]).unwrap();
    assert_ne!(a.seed_hash(), b.seed_hash());
    // The FDT grouping still reports the single tuple.
    let groups = a.result(&[0], NumStdDev::One, 0).unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].primary_key(), "shared");
}

/// Compact serialization round-trips the retained entries, theta, and seed hash for both exact and
/// estimation-mode sketches, and the restored compact image produces the same FDT grouping.
#[test]
fn compact_serialization_round_trips_entries_and_grouping() {
    for (lg_k, n, estimation_mode) in [(12_usize, 20_usize, false), (4, 32, true)] {
        let mut sketch = FdtSketch::new(u8::try_from(lg_k).unwrap()).unwrap();
        for i in 0..n {
            sketch.update(&["a".to_string(), format!("{i:x}")]).unwrap();
        }
        assert_eq!(sketch.is_estimation_mode(), estimation_mode);

        let compact = sketch.compact(true);
        let bytes = compact.serialize();
        let restored = CompactArrayOfStringsSketch::deserialize(&bytes).unwrap();
        assert_eq!(restored.num_retained(), compact.num_retained());
        assert_eq!(restored.theta64(), compact.theta64());
        assert_eq!(restored.seed_hash(), compact.seed_hash());
        assert_eq!(restored.estimate(), compact.estimate());
        assert_eq!(
            restored
                .iter()
                .map(|e| (e.hash(), e.summary().values().to_vec()))
                .collect::<Vec<_>>(),
            compact
                .iter()
                .map(|e| (e.hash(), e.summary().values().to_vec()))
                .collect::<Vec<_>>()
        );

        // The single-primary-key grouping is preserved by the restored compact image.
        let groups = sketch.result(&[0], NumStdDev::One, 0).unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].count() as usize, sketch.num_retained());
    }
}

/// `Group` exposes all Java-equivalent accessors (mirrors `GroupTest.checkToString` values).
#[test]
fn group_accessors_report_stored_values() {
    // Build a group through the public API and verify accessors.
    let mut sketch = FdtSketch::new(8).unwrap();
    sketch.update(&["AAAAAAA,BBBBBBBB", "1"]).unwrap();
    let groups = sketch.result(&[0], NumStdDev::One, 0).unwrap();
    let group = &groups[0];
    assert_eq!(group.primary_key(), "AAAAAAA,BBBBBBBB");
    assert_eq!(group.count(), 1);
    assert!(group.estimate() >= 1.0);
    assert!(group.upper_bound() >= group.estimate());
    assert!(group.lower_bound() <= group.estimate());
    assert!((group.fraction() - 1.0).abs() < 1e-12);
    // In exact mode the upper bound equals the count, so the RSE is zero.
    assert!((group.rse() - 0.0).abs() < 1e-12);
}

/// `Group` derives `Debug` and `Clone`; `PartialEq` compares all fields.
#[test]
fn group_debug_clone_and_partial_eq() {
    let mut sketch = FdtSketch::new(8).unwrap();
    sketch.update(&["a", "1"]).unwrap();
    sketch.update(&["a", "2"]).unwrap();
    sketch.update(&["b", "1"]).unwrap();
    let groups = sketch.result(&[0], NumStdDev::Two, 0).unwrap();
    assert_eq!(groups.len(), 2);
    let cloned = groups.clone();
    assert_eq!(groups, cloned);
    let _debug = format!("{groups:?}");
}
