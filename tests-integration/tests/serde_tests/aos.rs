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

use std::fs;

use datasketches::aos::ArrayOfStringsSketchBuilder;
use datasketches::aos::CompactArrayOfStringsSketch;
use datasketches::codec::SeededDeserializer;
use datasketches::error::ErrorKind;
use tests_integration::MAX_THETA;
use tests_integration::ZERO_HASH_SEED;
use tests_integration::aos_entries;

use crate::assert_deserialize_frames;
use crate::generated_bytes;
use crate::serialization_test_data;

const N_STD: [u64; 8] = [0, 1, 10, 100, 1_000, 10_000, 100_000, 1_000_000];

fn check_snapshot(stem: &str, cardinality: u64, expect_empty: bool, num_strings: Option<usize>) {
    let check_file = |language: &str| {
        let mut bytes = generated_bytes(language, stem);
        let sketch = CompactArrayOfStringsSketch::deserialize(&bytes)
            .unwrap_or_else(|err| panic!("{stem}_{language}: {err}"));

        assert_eq!(sketch.is_empty(), expect_empty, "{stem}_{language}");
        let expected = cardinality as f64;
        assert!(
            (sketch.estimate() - expected).abs() <= expected * 0.03,
            "estimate {} differs from {expected} for {stem}_{language}",
            sketch.estimate()
        );
        if let Some(n) = num_strings {
            for entry in sketch.iter() {
                assert_eq!(entry.summary().len(), n, "{stem}_{language}");
            }
        }

        let serialized = sketch.serialize();
        if language == "rust" {
            assert!(sketch.is_ordered(), "{stem}");
            assert_eq!(serialized, bytes, "round trip for {stem}");
        }
        let restored = CompactArrayOfStringsSketch::deserialize(&serialized).unwrap();
        assert_eq!(restored.serialize(), serialized, "{stem}_{language}");
        assert_eq!(restored.estimate(), sketch.estimate());
        for (expected, actual) in sketch.iter().zip(restored.iter()) {
            assert_eq!(actual.hash(), expected.hash());
            assert_eq!(actual.summary().values(), expected.summary().values());
        }
        bytes.push(0);
        assert_invalid_data(&bytes);
        sketch
    };

    let rust = check_file("rust");
    let entries = aos_entries(rust.iter());
    for language in ["java", "go"] {
        let peer = check_file(language);
        assert_eq!(entries, aos_entries(peer.iter()), "{stem}_{language}");
        assert_eq!(rust.theta64(), peer.theta64(), "{stem}_{language}");
    }
}

#[test]
fn generated_snapshots_match_across_languages() {
    for (family, num_strings) in [("aos_1", 1), ("aos_3", 3), ("aos_multikey", 1)] {
        for n in N_STD {
            check_snapshot(&format!("{family}_n{n}"), n, n == 0, Some(num_strings));
        }
    }
    check_snapshot("aos_1_non_empty_no_entries", 0, false, None);
    check_snapshot("aos_unicode", 3, false, None);
    check_snapshot("aos_empty_strings", 3, false, None);
}

#[test]
fn cpp_reference_fixtures_match_rust() {
    for (stem, count) in [
        ("aos_1_n0", 0),
        ("aos_1_n10", 10),
        ("aos_3_n10", 10),
        ("aos_multikey_n10", 10),
        ("aos_unicode", 3),
        ("aos_empty_strings", 3),
    ] {
        let path = serialization_test_data("reference_files", &format!("aos/{stem}_cpp.sk"));
        let cpp_bytes = fs::read(path).unwrap();
        let rust_bytes = generated_bytes("rust", stem);
        if count == 0 {
            assert_eq!(cpp_bytes, rust_bytes, "{stem}");
        }
        let cpp = CompactArrayOfStringsSketch::deserialize(&cpp_bytes).unwrap();
        let rust = CompactArrayOfStringsSketch::deserialize(&rust_bytes).unwrap();
        assert_eq!(cpp.num_retained(), count, "{stem}");
        assert_eq!(aos_entries(cpp.iter()), aos_entries(rust.iter()), "{stem}");
    }
}

#[test]
fn non_empty_images_without_entries_preserve_state_and_require_seed() {
    for language in ["java", "go", "rust"] {
        let bytes = generated_bytes(language, "aos_1_non_empty_no_entries");
        assert_eq!(bytes[0], 3, "expected a three-word preamble for {language}");
        assert_eq!(
            bytes[5] & (1 << 2),
            0,
            "unexpected empty flag for {language}"
        );
        let sketch = CompactArrayOfStringsSketch::deserialize(&bytes).unwrap();

        assert!(!sketch.is_empty(), "{language}");
        assert_eq!(sketch.num_retained(), 0, "{language}");
        assert!(sketch.theta64() < MAX_THETA, "{language}");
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
        assert_eq!(error.kind(), ErrorKind::InvalidData, "{language}");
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
    let expected = generated_bytes("java", "aos_1_n0");
    let other_seed_hash = ArrayOfStringsSketchBuilder::default()
        .build()
        .unwrap()
        .seed_hash();
    let expected_seed_hash = ArrayOfStringsSketchBuilder::default()
        .seed(123)
        .build()
        .unwrap()
        .seed_hash();

    let go_bytes = generated_bytes("go", "aos_1_n0");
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

fn assert_invalid_data(bytes: &[u8]) {
    let error = CompactArrayOfStringsSketch::deserialize(bytes).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

#[test]
fn truncated_images_are_rejected() {
    let bytes = generated_bytes("rust", "aos_3_n10");
    for end in [0, 1, 7, 15, 16, 23, 24, bytes.len() - 1] {
        assert_invalid_data(&bytes[..end]);
    }
}

#[test]
fn invalid_header_fields_are_rejected() {
    let bytes = generated_bytes("rust", "aos_3_n10");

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
    let bytes = generated_bytes("rust", "aos_3_n10");

    let mut zero_entries = bytes.clone();
    zero_entries[8..12].fill(0);
    assert_invalid_data(&zero_entries);

    let mut excessive_entries = bytes;
    excessive_entries[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
    assert_invalid_data(&excessive_entries);
}

#[test]
fn invalid_hashes_are_rejected() {
    let bytes = generated_bytes("rust", "aos_3_n10");

    let mut zero_hash = bytes.clone();
    zero_hash[16..24].fill(0);
    assert_invalid_data(&zero_hash);

    let mut hash_above_theta = bytes.clone();
    hash_above_theta[16..24].copy_from_slice(&MAX_THETA.to_le_bytes());
    assert_invalid_data(&hash_above_theta);

    let mut unordered_hashes = bytes;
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
    let mut corrupted = generated_bytes("rust", "aos_3_n10");
    // The first summary starts at byte 24 with a four-byte length followed by num_nodes.
    corrupted[28] = 128;
    assert_invalid_data(&corrupted);
}

#[test]
fn summary_total_bytes_mismatch_is_rejected() {
    let bytes = generated_bytes("rust", "aos_3_n10");
    // total_bytes at offset 24..28. Inflate it without adding content.
    let mut inflated = bytes.clone();
    let total = u32::from_le_bytes(inflated[24..28].try_into().unwrap());
    inflated[24..28].copy_from_slice(&(total + 100).to_le_bytes());
    assert_invalid_data(&inflated);

    // Shrink total_bytes below the minimum for its node count.
    let mut deflated = bytes;
    deflated[24..28].copy_from_slice(&3u32.to_le_bytes());
    assert_invalid_data(&deflated);
}

#[test]
fn invalid_utf8_summary_is_rejected() {
    let mut corrupted = generated_bytes("rust", "aos_3_n10");
    // First string begins after total_bytes(4) + num_nodes(1) + length(4) = offset 33, length 2.
    // Overwrite the two string bytes with an invalid UTF-8 continuation-only sequence.
    corrupted[33] = 0x80;
    corrupted[34] = 0x80;
    assert_invalid_data(&corrupted);
}

#[test]
fn truncated_summary_is_rejected() {
    let mut corrupted = generated_bytes("rust", "aos_3_n10");
    // Declare a string length larger than the remaining buffer of the first summary.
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
            assert_eq!(
                aos_entries(decoded_direct.iter()),
                aos_entries(decoded_sketch.iter())
            );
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

        assert_eq!(aos_entries(restored.iter()), aos_entries(sketch.iter()));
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
