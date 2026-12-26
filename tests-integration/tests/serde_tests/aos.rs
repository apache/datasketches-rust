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

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::path::PathBuf;

use datasketches::aos::ArrayOfStringsSketchBuilder;
use datasketches::aos::CompactArrayOfStringsSketch;
use datasketches::codec::SeededDeserializer;
use datasketches::error::ErrorKind;
use tests_integration::MAX_THETA;
use tests_integration::ZERO_HASH_SEED;

use crate::assert_deserialize_frames;
use crate::serialization_test_data;

const N_STD: [u64; 8] = [0, 1, 10, 100, 1_000, 10_000, 100_000, 1_000_000];

/// Expected number of strings per summary for each fixture family.
fn expected_num_strings(filename: &str) -> Option<usize> {
    if filename.starts_with("aos_1_") {
        Some(1)
    } else if filename.starts_with("aos_3_") {
        Some(3)
    } else if filename.starts_with("aos_multikey_") {
        Some(1)
    } else {
        None
    }
}

fn test_sketch_file(
    path: PathBuf,
    expected_cardinality: u64,
    expect_empty: bool,
    num_strings: Option<usize>,
) {
    let mut bytes = fs::read(&path).unwrap();
    let sketch = CompactArrayOfStringsSketch::deserialize(&bytes)
        .unwrap_or_else(|err| panic!("deserialization failed for {}: {err}", path.display()));

    assert_eq!(sketch.is_empty(), expect_empty, "{}", path.display());
    let expected = expected_cardinality as f64;
    let tolerance = expected * 0.03;
    assert!(
        (sketch.estimate() - expected).abs() <= tolerance,
        "estimate {} differs from {expected} for {}",
        sketch.estimate(),
        path.display()
    );
    for entry in sketch.iter() {
        if let Some(n) = num_strings {
            assert_eq!(entry.summary().len(), n, "{}", path.display());
        }
    }

    let serialized = sketch.serialize();
    let restored = CompactArrayOfStringsSketch::deserialize(&serialized).unwrap();
    assert_eq!(restored.serialize(), serialized, "{}", path.display());
    assert_eq!(restored.estimate(), sketch.estimate());
    for (expected_entry, actual) in sketch.iter().zip(restored.iter()) {
        assert_eq!(actual.hash(), expected_entry.hash());
        assert_eq!(actual.summary().values(), expected_entry.summary().values());
    }
    bytes.push(0);
    assert_eq!(
        CompactArrayOfStringsSketch::deserialize(&bytes)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData,
    );
}

#[test]
fn java_compatibility() {
    for n in N_STD {
        for num_values in [1_u8, 3] {
            let filename = format!("aos_{num_values}_n{n}_java.sk");
            test_sketch_file(
                serialization_test_data("java_generated_files", &filename),
                n,
                n == 0,
                Some(usize::from(num_values)),
            );
        }
    }
    for n in N_STD {
        let filename = format!("aos_multikey_n{n}_java.sk");
        test_sketch_file(
            serialization_test_data("java_generated_files", &filename),
            n,
            n == 0,
            Some(1),
        );
    }
    test_sketch_file(
        serialization_test_data("java_generated_files", "aos_1_non_empty_no_entries_java.sk"),
        0,
        false,
        None,
    );
    test_sketch_file(
        serialization_test_data("java_generated_files", "aos_unicode_java.sk"),
        3,
        false,
        None,
    );
    test_sketch_file(
        serialization_test_data("java_generated_files", "aos_empty_strings_java.sk"),
        3,
        false,
        None,
    );
}

#[test]
fn go_compatibility() {
    for n in N_STD {
        for num_values in [1_u8, 3] {
            let filename = format!("aos_{num_values}_n{n}_go.sk");
            test_sketch_file(
                serialization_test_data("go_generated_files", &filename),
                n,
                n == 0,
                Some(usize::from(num_values)),
            );
        }
    }
    for n in N_STD {
        let filename = format!("aos_multikey_n{n}_go.sk");
        test_sketch_file(
            serialization_test_data("go_generated_files", &filename),
            n,
            n == 0,
            Some(1),
        );
    }
    test_sketch_file(
        serialization_test_data("go_generated_files", "aos_1_non_empty_no_entries_go.sk"),
        0,
        false,
        None,
    );
    test_sketch_file(
        serialization_test_data("go_generated_files", "aos_unicode_go.sk"),
        3,
        false,
        None,
    );
    test_sketch_file(
        serialization_test_data("go_generated_files", "aos_empty_strings_go.sk"),
        3,
        false,
        None,
    );
}

#[test]
fn rust_strict_roundtrip() {
    let rust_files = [
        "aos_1_n0_rust.sk",
        "aos_1_n1_rust.sk",
        "aos_1_n10_rust.sk",
        "aos_1_n100_rust.sk",
        "aos_1_n1000_rust.sk",
        "aos_1_n10000_rust.sk",
        "aos_1_n100000_rust.sk",
        "aos_1_n1000000_rust.sk",
        "aos_3_n0_rust.sk",
        "aos_3_n1_rust.sk",
        "aos_3_n10_rust.sk",
        "aos_3_n100_rust.sk",
        "aos_3_n1000_rust.sk",
        "aos_3_n10000_rust.sk",
        "aos_3_n100000_rust.sk",
        "aos_3_n1000000_rust.sk",
        "aos_multikey_n0_rust.sk",
        "aos_multikey_n1_rust.sk",
        "aos_multikey_n10_rust.sk",
        "aos_multikey_n100_rust.sk",
        "aos_multikey_n1000_rust.sk",
        "aos_multikey_n10000_rust.sk",
        "aos_multikey_n100000_rust.sk",
        "aos_multikey_n1000000_rust.sk",
        "aos_1_non_empty_no_entries_rust.sk",
        "aos_unicode_rust.sk",
        "aos_empty_strings_rust.sk",
    ];
    for filename in rust_files {
        let path = serialization_test_data("rust_generated_files", filename);
        let bytes = fs::read(&path).unwrap();
        let sketch = CompactArrayOfStringsSketch::deserialize(&bytes).unwrap();
        assert!(sketch.is_ordered(), "{filename}");
        assert_eq!(sketch.serialize(), bytes, "round trip for {filename}");
        let cardinality = if filename.contains("non_empty_no_entries") {
            0
        } else if filename.contains("unicode") || filename.contains("empty_strings") {
            3
        } else if filename.contains("_n0_") {
            0
        } else {
            filename
                .split("_n")
                .nth(1)
                .and_then(|rest| rest.split('_').next())
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
        };
        let expect_empty = filename.contains("_n0_") && !filename.contains("non_empty");
        test_sketch_file(
            path,
            cardinality,
            expect_empty,
            expected_num_strings(filename),
        );
    }
}

fn entries(path: &Path) -> BTreeMap<u64, Vec<String>> {
    let bytes = fs::read(path).unwrap();
    CompactArrayOfStringsSketch::deserialize(&bytes)
        .unwrap()
        .iter()
        .map(|entry| (entry.hash(), entry.summary().values().to_vec()))
        .collect()
}

#[test]
fn cross_language_summaries_match_by_hash() {
    let cpp = entries(&serialization_test_data(
        "reference_files",
        "aos/aos_3_n10_cpp.sk",
    ));
    let java = entries(&serialization_test_data(
        "java_generated_files",
        "aos_3_n10_java.sk",
    ));
    let rust = entries(&serialization_test_data(
        "rust_generated_files",
        "aos_3_n10_rust.sk",
    ));
    let go = entries(&serialization_test_data(
        "go_generated_files",
        "aos_3_n10_go.sk",
    ));

    assert_eq!(java.len(), 10);
    assert_eq!(cpp, java);
    assert_eq!(rust, java);
    assert_eq!(go, java);
}

/// Builds the 27 snapshot stems shared by the Rust, Java, and Go generators: eight stream sizes for
/// each of the `aos_1`, `aos_3`, and `aos_multikey` families plus the three special cases.
fn snapshot_stems() -> Vec<String> {
    let mut stems = Vec::new();
    for family in ["aos_1", "aos_3", "aos_multikey"] {
        for n in N_STD {
            stems.push(format!("{family}_n{n}"));
        }
    }
    stems.extend([
        "aos_1_non_empty_no_entries".to_string(),
        "aos_unicode".to_string(),
        "aos_empty_strings".to_string(),
    ]);
    assert_eq!(stems.len(), 27);
    stems
}

fn decoded(path: &Path) -> CompactArrayOfStringsSketch {
    let bytes = fs::read(path).unwrap();
    CompactArrayOfStringsSketch::deserialize(&bytes)
        .unwrap_or_else(|err| panic!("deserialization failed for {}: {err}", path.display()))
}

#[test]
fn cross_language_rust_java_go_match_across_all_snapshots() {
    for stem in snapshot_stems() {
        let rust = decoded(&serialization_test_data(
            "rust_generated_files",
            &format!("{stem}_rust.sk"),
        ));
        let java = decoded(&serialization_test_data(
            "java_generated_files",
            &format!("{stem}_java.sk"),
        ));
        let go = decoded(&serialization_test_data(
            "go_generated_files",
            &format!("{stem}_go.sk"),
        ));

        let rust_entries: BTreeMap<u64, Vec<String>> = rust
            .iter()
            .map(|entry| (entry.hash(), entry.summary().values().to_vec()))
            .collect();
        let java_entries: BTreeMap<u64, Vec<String>> = java
            .iter()
            .map(|entry| (entry.hash(), entry.summary().values().to_vec()))
            .collect();
        let go_entries: BTreeMap<u64, Vec<String>> = go
            .iter()
            .map(|entry| (entry.hash(), entry.summary().values().to_vec()))
            .collect();

        assert_eq!(rust_entries, java_entries, "rust vs java: {stem}");
        assert_eq!(rust_entries, go_entries, "rust vs go: {stem}");
        assert_eq!(
            java.is_empty(),
            rust.is_empty(),
            "is_empty mismatch: {stem}"
        );
        assert_eq!(java.theta64(), rust.theta64(), "theta mismatch: {stem}");
        assert_eq!(go.theta64(), rust.theta64(), "theta mismatch (go): {stem}");
    }
}

#[test]
fn cpp_reference_fixtures_decode_and_match_java() {
    for name in [
        "aos_1_n0_cpp.sk",
        "aos_1_n10_cpp.sk",
        "aos_3_n10_cpp.sk",
        "aos_multikey_n10_cpp.sk",
        "aos_unicode_cpp.sk",
        "aos_empty_strings_cpp.sk",
    ] {
        let path = serialization_test_data("reference_files", &format!("aos/{name}"));
        let java_name = name.replace("_cpp", "_java");
        let cpp = entries(&path);
        let java = entries(&serialization_test_data("java_generated_files", &java_name));
        assert_eq!(cpp, java, "{name}");
    }
}

#[test]
fn cpp_reference_fixtures_match_rust() {
    for name in [
        "aos_1_n0_cpp.sk",
        "aos_1_n10_cpp.sk",
        "aos_3_n10_cpp.sk",
        "aos_multikey_n10_cpp.sk",
        "aos_unicode_cpp.sk",
        "aos_empty_strings_cpp.sk",
    ] {
        let cpp_path = serialization_test_data("reference_files", &format!("aos/{name}"));
        let rust_name = name.replace("_cpp", "_rust");
        let cpp = entries(&cpp_path);
        let rust = entries(&serialization_test_data("rust_generated_files", &rust_name));
        assert_eq!(cpp, rust, "{name}");

        // The canonical empty image is byte-identical across C++ and Rust.
        if name == "aos_1_n0_cpp.sk" {
            assert_eq!(
                fs::read(&cpp_path).unwrap(),
                fs::read(serialization_test_data("rust_generated_files", &rust_name)).unwrap(),
                "{name}"
            );
        }
    }
}

#[test]
fn non_empty_images_without_entries_preserve_state_and_require_seed() {
    for (directory, suffix) in [
        ("java_generated_files", "java"),
        ("go_generated_files", "go"),
        ("rust_generated_files", "rust"),
    ] {
        let filename = format!("aos_1_non_empty_no_entries_{suffix}.sk");
        let path = serialization_test_data(directory, &filename);
        let bytes = fs::read(&path).unwrap();
        let sketch = CompactArrayOfStringsSketch::deserialize(&bytes).unwrap();

        assert!(!sketch.is_empty(), "{filename}");
        assert_eq!(sketch.num_retained(), 0, "{filename}");
        assert!(sketch.theta64() < MAX_THETA, "{filename}");
        let serialized = sketch.serialize();
        assert_eq!(
            CompactArrayOfStringsSketch::deserialize(&serialized)
                .unwrap()
                .serialize(),
            serialized
        );
        let error =
            CompactArrayOfStringsSketch::deserialize_with(&bytes, SeededDeserializer::new(8))
                .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData, "{filename}");
    }
}

#[test]
fn empty_serialization_matches_the_cpp_canonical_image() {
    let expected = fs::read(serialization_test_data(
        "reference_files",
        "aos/aos_1_n0_cpp.sk",
    ))
    .unwrap();
    let sketch = ArrayOfStringsSketchBuilder::default()
        .seed(123)
        .build()
        .unwrap()
        .compact(true);
    assert_eq!(sketch.serialize(), expected);
}

#[test]
fn empty_deserialization_uses_the_supplied_seed() {
    let expected = fs::read(serialization_test_data(
        "java_generated_files",
        "aos_1_n0_java.sk",
    ))
    .unwrap();
    let other_seed_hash = ArrayOfStringsSketchBuilder::default()
        .build()
        .unwrap()
        .seed_hash();
    let expected_seed_hash = ArrayOfStringsSketchBuilder::default()
        .seed(123)
        .build()
        .unwrap()
        .seed_hash();

    let go_bytes = fs::read(serialization_test_data(
        "go_generated_files",
        "aos_1_n0_go.sk",
    ))
    .unwrap();
    assert_ne!(u16::from_le_bytes(go_bytes[6..8].try_into().unwrap()), 0);
    let go_restored =
        CompactArrayOfStringsSketch::deserialize_with(&go_bytes, SeededDeserializer::new(123))
            .unwrap();
    assert!(go_restored.is_empty());
    assert_eq!(go_restored.seed_hash(), expected_seed_hash);

    for stored_seed_hash in [0, other_seed_hash] {
        let mut bytes = expected.clone();
        bytes[6..8].copy_from_slice(&stored_seed_hash.to_le_bytes());
        let restored =
            CompactArrayOfStringsSketch::deserialize_with(&bytes, SeededDeserializer::new(123))
                .unwrap();
        assert!(restored.is_empty());
        assert_eq!(restored.seed_hash(), expected_seed_hash);
    }

    let error = CompactArrayOfStringsSketch::deserialize_with(
        &expected,
        SeededDeserializer::new(ZERO_HASH_SEED),
    )
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

/// Non-canonical empty images that set IS_EMPTY with a multi-word preamble are rejected. The
/// canonical empty compact Tuple image is the single-word preamble (`pre_longs = 1`).
#[test]
fn non_canonical_empty_images_are_rejected() {
    // pre_longs = 2, ser_ver = 3, family = 9 (TUPLE), sketch_type = 1, unused = 0,
    // flags = IS_EMPTY | COMPACT | READ_ONLY = 0x0e, seed_hash = 0, count = 0, unused = 0.
    let pre_longs_2_empty: [u8; 16] = [2, 3, 9, 1, 0, 0x0e, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    assert_invalid_data(&pre_longs_2_empty);

    // pre_longs = 3, IS_EMPTY, count = 0, theta = MAX_THETA is also non-canonical for Tuple empty.
    let mut pre_longs_3_empty = vec![3, 3, 9, 1, 0, 0x0e, 0, 0];
    pre_longs_3_empty.extend_from_slice(&0u32.to_le_bytes());
    pre_longs_3_empty.extend_from_slice(&0u32.to_le_bytes());
    pre_longs_3_empty.extend_from_slice(&MAX_THETA.to_le_bytes());
    assert_invalid_data(&pre_longs_3_empty);

    // The canonical empty (pre_longs = 1) still decodes.
    let canonical: [u8; 8] = [1, 3, 9, 1, 0, 0x0e, 0, 0];
    let restored = CompactArrayOfStringsSketch::deserialize(&canonical).unwrap();
    assert!(restored.is_empty());
}

/// The frame deserializer rejects the same non-canonical empty image and never consumes it.
#[test]
fn non_canonical_empty_images_are_rejected_by_frame_decoder() {
    let pre_longs_2_empty: [u8; 16] = [2, 3, 9, 1, 0, 0x0e, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    let error = CompactArrayOfStringsSketch::deserialize_frame(&pre_longs_2_empty).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);

    let error = CompactArrayOfStringsSketch::deserialize_frame_with(
        &pre_longs_2_empty,
        SeededDeserializer::new(123),
    )
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

/// The canonical empty serial-version-3 preamble is checked against the full upstream mask
/// shared with DataSketches C++ `check_empty_v3` and Java `checkEmptyPre0`: pre_longs, serial
/// version, family, sketch type, the unused byte 4, and the read-only/empty/compact flags must
/// match exactly; the reserved, single-item, and high two flag bits must be clear; the ordered
/// flag and the seed hash are ignored. The canonical Java empty image used by this test is
/// `[1, 3, 9, 1, 0, 0x0E, 0, 0]` (no ordered flag); the canonical C++/Rust/Go empties set ordered
/// (`0x1E`). Both decode, and so do Go empties carrying a nonzero seed hash.
#[test]
fn canonical_empty_v3_preamble_mask_is_enforced() {
    // Legal empties: ordered flag absent (Java) or present (C++/Rust/Go), seed hash zero or not.
    let java_empty: [u8; 8] = [1, 3, 9, 1, 0, 0x0e, 0, 0];
    let cpp_empty: [u8; 8] = [1, 3, 9, 1, 0, 0x1e, 0, 0];
    let mut go_empty = cpp_empty;
    go_empty[6..8].copy_from_slice(&0x93CCu16.to_le_bytes());
    for bytes in [
        java_empty.as_slice(),
        cpp_empty.as_slice(),
        go_empty.as_slice(),
    ] {
        let restored = CompactArrayOfStringsSketch::deserialize(bytes).unwrap();
        assert!(restored.is_empty(), "{bytes:02x?}");
        assert_eq!(restored.num_retained(), 0);
        assert_eq!(restored.theta64(), MAX_THETA);
    }
    // The frame decoder accepts the same canonical empties and returns the whole 8-byte image.
    let (restored, rest) = CompactArrayOfStringsSketch::deserialize_frame(&cpp_empty).unwrap();
    assert!(restored.is_empty());
    assert!(rest.is_empty());
}

/// Each examined byte or flag bit that diverges from the canonical empty v3 mask is rejected by
/// both the whole-slice and frame decoders. Non-empty no-entries images (which set a multi-word
/// preamble with count = 0 and theta < MAX_THETA) are still accepted.
#[test]
fn non_canonical_empty_v3_preamble_fields_are_rejected() {
    let canonical: [u8; 8] = [1, 3, 9, 1, 0, 0x1e, 0, 0];

    // Single-word (pre_longs = 1) images with IS_EMPTY set but a non-canonical preamble field.
    // (index, value) pairs that break the canonical-empty mask.
    let mutations: &[(usize, u8, &str)] = &[
        (0, 3, "pre_longs != 1"),
        (1, 4, "serial_version != 3"),
        (2, 3, "family != 9"),
        (3, 5, "sketch_type != 1"),
        (4, 1, "unused byte 4 nonzero"),
        // flags missing READ_ONLY (EMPTY|COMPACT only = 0x0C)
        (5, 0x0c, "flags missing READ_ONLY"),
        // flags missing COMPACT (READ_ONLY|EMPTY only = 0x06)
        (5, 0x06, "flags missing COMPACT"),
        // reserved flag bit 0 set (0x1F)
        (5, 0x1f, "reserved flag bit set"),
        // single-item flag bit 5 set (0x3E)
        (5, 0x3e, "single-item flag bit set"),
        // high flag bit 6 set (0x5E)
        (5, 0x5e, "high flag bit 6 set"),
        // high flag bit 7 set (0x9E)
        (5, 0x9e, "high flag bit 7 set"),
    ];
    for &(index, value, label) in mutations {
        let mut corrupted = canonical;
        corrupted[index] = value;
        let err = CompactArrayOfStringsSketch::deserialize(&corrupted).unwrap_err();
        assert_eq!(
            err.kind(),
            ErrorKind::InvalidData,
            "{label}: {corrupted:02x?}"
        );
        let err = CompactArrayOfStringsSketch::deserialize_frame(&corrupted).unwrap_err();
        assert_eq!(
            err.kind(),
            ErrorKind::InvalidData,
            "frame {label}: {corrupted:02x?}"
        );
    }

    // A canonical empty with a nonzero seed hash still decodes (seed hash is ignored by the mask).
    let mut nonzero_seed = canonical;
    nonzero_seed[6..8].copy_from_slice(&0x1234u16.to_le_bytes());
    let restored = CompactArrayOfStringsSketch::deserialize(&nonzero_seed).unwrap();
    assert!(restored.is_empty());
}

/// A non-empty no-entries image (multi-word preamble, count = 0, theta < MAX_THETA) is accepted by
/// the same decoder path and is distinct from the canonical empty single-word image.
#[test]
fn non_empty_no_entries_image_is_accepted() {
    let path =
        serialization_test_data("java_generated_files", "aos_1_non_empty_no_entries_java.sk");
    let bytes = fs::read(&path).unwrap();
    assert_eq!(bytes[0], 3, "fixture is a three-word preamble");
    assert_eq!(bytes[5] & (1 << 2), 0, "fixture is not empty");
    let sketch = CompactArrayOfStringsSketch::deserialize(&bytes).unwrap();
    assert!(!sketch.is_empty());
    assert_eq!(sketch.num_retained(), 0);
    assert!(sketch.theta64() < MAX_THETA);
}

fn assert_invalid_data(bytes: &[u8]) {
    let error = CompactArrayOfStringsSketch::deserialize(bytes).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

#[test]
fn truncated_images_are_rejected() {
    let bytes = fs::read(serialization_test_data(
        "rust_generated_files",
        "aos_3_n10_rust.sk",
    ))
    .unwrap();
    for end in [0, 1, 7, 15, 16, 23, 24, bytes.len() - 1] {
        assert_invalid_data(&bytes[..end]);
    }
}

#[test]
fn invalid_header_fields_are_rejected() {
    let bytes = fs::read(serialization_test_data(
        "rust_generated_files",
        "aos_3_n10_rust.sk",
    ))
    .unwrap();

    // pre_longs (must be 1/2/3), serial_version (must be 3 or legacy), family (must be 9),
    // sketch_type (must be 1 or legacy 5).
    for (index, value) in [(0, 4), (1, 2), (2, 3), (3, 2)] {
        let mut corrupted = bytes.clone();
        corrupted[index] = value;
        assert_invalid_data(&corrupted);
    }

    let mut empty_with_entries = bytes.clone();
    empty_with_entries[5] |= 1 << 2;
    assert_invalid_data(&empty_with_entries);

    let error = CompactArrayOfStringsSketch::deserialize_with(&bytes, SeededDeserializer::new(8))
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

#[test]
fn invalid_entry_counts_are_rejected_before_allocation() {
    let bytes = fs::read(serialization_test_data(
        "rust_generated_files",
        "aos_3_n10_rust.sk",
    ))
    .unwrap();

    let mut zero_entries = bytes.clone();
    zero_entries[8..12].fill(0);
    assert_invalid_data(&zero_entries);

    let mut excessive_entries = bytes.clone();
    excessive_entries[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
    assert_invalid_data(&excessive_entries);
}

#[test]
fn invalid_hashes_are_rejected() {
    let bytes = fs::read(serialization_test_data(
        "rust_generated_files",
        "aos_3_n10_rust.sk",
    ))
    .unwrap();

    let mut zero_hash = bytes.clone();
    zero_hash[16..24].fill(0);
    assert_invalid_data(&zero_hash);

    let mut hash_above_theta = bytes.clone();
    hash_above_theta[16..24].copy_from_slice(&MAX_THETA.to_le_bytes());
    assert_invalid_data(&hash_above_theta);

    let mut unordered_hashes = bytes.clone();
    let first_hash: [u8; 8] = unordered_hashes[16..24].try_into().unwrap();
    let second_hash: [u8; 8] = unordered_hashes[24..32].try_into().unwrap();
    unordered_hashes[16..24].copy_from_slice(&second_hash);
    unordered_hashes[24..32].copy_from_slice(&first_hash);
    assert_invalid_data(&unordered_hashes);
}

#[test]
fn duplicate_hashes_are_rejected_in_unordered_images() {
    let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
    for key in 0..10_u64 {
        sketch.update(key, [key.to_string()]).unwrap();
    }
    let mut bytes = sketch.compact(false).serialize();
    assert_eq!(bytes[5] & (1 << 4), 0);
    let first_hash: [u8; 8] = bytes[16..24].try_into().unwrap();
    bytes[24..32].copy_from_slice(&first_hash);

    assert_invalid_data(&bytes);
}

#[test]
fn num_nodes_above_127_is_rejected() {
    let bytes = fs::read(serialization_test_data(
        "rust_generated_files",
        "aos_3_n10_rust.sk",
    ))
    .unwrap();
    // First summary begins at offset 24 (hash) + 8 = 32? No: hash is 16..24, total_bytes 24..28,
    // num_nodes at offset 28. Set num_nodes to 128.
    let mut corrupted = bytes.clone();
    corrupted[28] = 128;
    assert_invalid_data(&corrupted);
}

#[test]
fn summary_total_bytes_mismatch_is_rejected() {
    let bytes = fs::read(serialization_test_data(
        "rust_generated_files",
        "aos_3_n10_rust.sk",
    ))
    .unwrap();
    // total_bytes at offset 24..28. Inflate it without adding content.
    let mut inflated = bytes.clone();
    let total = u32::from_le_bytes(inflated[24..28].try_into().unwrap());
    inflated[24..28].copy_from_slice(&(total + 100).to_le_bytes());
    assert_invalid_data(&inflated);

    // Shrink total_bytes below the minimum for its node count.
    let mut deflated = bytes.clone();
    deflated[24..28].copy_from_slice(&3u32.to_le_bytes());
    assert_invalid_data(&deflated);
}

#[test]
fn invalid_utf8_summary_is_rejected() {
    let bytes = fs::read(serialization_test_data(
        "rust_generated_files",
        "aos_3_n10_rust.sk",
    ))
    .unwrap();
    // First string begins after total_bytes(4) + num_nodes(1) + length(4) = offset 33, length 2.
    // Overwrite the two string bytes with an invalid UTF-8 continuation-only sequence.
    let mut corrupted = bytes.clone();
    corrupted[33] = 0x80;
    corrupted[34] = 0x80;
    assert_invalid_data(&corrupted);
}

#[test]
fn truncated_summary_is_rejected() {
    let bytes = fs::read(serialization_test_data(
        "rust_generated_files",
        "aos_3_n10_rust.sk",
    ))
    .unwrap();
    // Declare a string length larger than the remaining buffer of the first summary.
    let mut corrupted = bytes.clone();
    corrupted[29..33].copy_from_slice(&u32::MAX.to_le_bytes());
    assert_invalid_data(&corrupted);
}

#[test]
fn direct_union_serialization_matches_compact_sketch_path() {
    use datasketches::aos::ArrayOfStringsUnionBuilder;

    let empty = ArrayOfStringsUnionBuilder::default().build().unwrap();
    for ordered in [true, false] {
        assert_eq!(
            empty.serialize(ordered),
            empty.to_sketch(ordered).serialize()
        );
    }

    let seed = 123;
    for (lg_k, union_p, input_p, count) in [
        (5, 1.0, 1.0, 0_u64),
        (5, 1.0, 1.0, 1),
        (5, 1.0, 1.0, 20),
        (5, 1.0, 1.0, 5_000),
        (10, 1.0, 1.0, 5_000),
        (8, 0.5, 1.0, 5_000),
        (5, 1e-12, 1.0, 10),
        (5, 1.0, 0.1, 200),
    ] {
        let mut a = ArrayOfStringsSketchBuilder::default()
            .seed(seed)
            .build()
            .unwrap();
        let mut b = ArrayOfStringsSketchBuilder::default()
            .seed(seed)
            .sampling_probability(input_p)
            .build()
            .unwrap();
        for key in 0..count {
            a.update(key, [key.to_string(), "x".to_string()]).unwrap();
            b.update(key + count / 2, ["y".to_string()]).unwrap();
        }

        let mut union = ArrayOfStringsUnionBuilder::default()
            .seed(seed)
            .lg_k(lg_k)
            .sampling_probability(union_p)
            .build()
            .unwrap();
        union.update(&a).unwrap();
        union.update(&b).unwrap();

        for ordered in [true, false] {
            let direct = union.serialize(ordered);
            let via_sketch = union.to_sketch(ordered).serialize();
            if ordered {
                assert_eq!(direct, via_sketch);
            }
            let decoded_direct = CompactArrayOfStringsSketch::deserialize_with(
                &direct,
                SeededDeserializer::new(seed),
            )
            .unwrap();
            let decoded_sketch = CompactArrayOfStringsSketch::deserialize_with(
                &via_sketch,
                SeededDeserializer::new(seed),
            )
            .unwrap();
            assert_eq!(decoded_direct.is_empty(), decoded_sketch.is_empty());
            assert_eq!(decoded_direct.is_ordered(), decoded_sketch.is_ordered());
            assert_eq!(decoded_direct.theta64(), decoded_sketch.theta64());
            assert_eq!(decoded_direct.seed_hash(), decoded_sketch.seed_hash());
            let map_direct: BTreeMap<_, _> = decoded_direct
                .iter()
                .map(|e| (e.hash(), e.summary().values().to_vec()))
                .collect();
            let map_sketch: BTreeMap<_, _> = decoded_sketch
                .iter()
                .map(|e| (e.hash(), e.summary().values().to_vec()))
                .collect();
            assert_eq!(map_direct, map_sketch);
        }
    }
}

#[test]
fn compact_round_trip_preserves_values() {
    let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
    for i in 0..100_u64 {
        sketch
            .update(i, [i.to_string(), (i * 2).to_string(), (i * 3).to_string()])
            .unwrap();
    }
    for ordered in [false, true] {
        let bytes = sketch.compact(ordered).serialize();
        let restored = CompactArrayOfStringsSketch::deserialize(&bytes).unwrap();
        assert_eq!(restored.is_ordered(), ordered);
        assert_eq!(restored.serialize(), bytes);

        let mut expected: Vec<_> = sketch
            .iter()
            .map(|entry| (entry.hash(), entry.summary().values().to_vec()))
            .collect();
        expected.sort_unstable_by_key(|entry| entry.0);
        let mut actual: Vec<_> = restored
            .iter()
            .map(|entry| (entry.hash(), entry.summary().values().to_vec()))
            .collect();
        actual.sort_unstable_by_key(|entry| entry.0);
        assert_eq!(actual, expected);
    }
}

#[test]
fn deserialize_frame_returns_remainder_and_rejects_invalid_data() {
    let first = ArrayOfStringsSketchBuilder::default()
        .build()
        .unwrap()
        .compact(true)
        .serialize();
    let mut sketch = ArrayOfStringsSketchBuilder::default()
        .seed(123)
        .build()
        .unwrap();
    sketch.update(7, ["alpha", "beta"]).unwrap();
    let second = sketch.compact(true).serialize();
    let (decoded_first, decoded_second) = assert_deserialize_frames(
        &first,
        &second,
        CompactArrayOfStringsSketch::deserialize_frame,
        |bytes| {
            CompactArrayOfStringsSketch::deserialize_frame_with(bytes, SeededDeserializer::new(123))
        },
    );
    assert!(decoded_first.is_empty());
    assert_eq!(decoded_second.serialize(), second);
}
