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
use std::path::PathBuf;

use datasketches::codec::BytesWriter;
use datasketches::codec::SeededDeserializer;
use datasketches::common::NumStdDev;
use datasketches::error::ErrorKind;
use datasketches::theta::CompactThetaSketch;
use datasketches::theta::ThetaSketchBuilder;
use datasketches::theta::ThetaUnionBuilder;
use googletest::assert_that;
use googletest::prelude::near;
use tests_integration::ZERO_HASH_SEED;

use crate::assert_deserialize_frames;
use crate::serialization_test_data;

fn serialize_v2_exact(entries: &[u64]) -> Vec<u8> {
    let current = ThetaSketchBuilder::default().build().unwrap().compact(true);
    let current_bytes = current.serialize();
    let mut writer = BytesWriter::with_capacity((2 + entries.len()) * size_of::<u64>());
    writer.write_u8(2); // preamble longs
    writer.write_u8(2); // serialization version
    writer.write_u8(current_bytes[2]); // theta family ID
    writer.write_u8(0); // unused
    writer.write_u16_le(0); // unused
    writer.write_u16_le(current.seed_hash());
    writer.write_u32_le(entries.len() as u32);
    writer.write_u32_le(0); // unused
    for &entry in entries {
        writer.write_u64_le(entry);
    }
    writer.into_bytes()
}

fn test_sketch_file(path: PathBuf, expected_cardinality: usize, use_compressed_round_trip: bool) {
    let expected = expected_cardinality as f64;

    let mut bytes = fs::read(&path).unwrap();
    let sketch1 = CompactThetaSketch::deserialize(&bytes).unwrap();
    let estimate1 = sketch1.estimate();
    assert_that!(estimate1, near(expected, expected * 0.03));

    // Serialize and deserialize again to test round-trip.
    let serialized_bytes = if use_compressed_round_trip {
        sketch1.serialize_compressed()
    } else {
        sketch1.serialize()
    };
    let sketch2 = CompactThetaSketch::deserialize(&serialized_bytes).unwrap_or_else(|err| {
        panic!(
            "Deserialization failed after round-trip for {}: {}",
            path.display(),
            err
        )
    });

    // Theta snapshots from other implementations are not required to match byte-for-byte output
    // from this implementation. Verify our own serialization is stable instead.
    let serialized_bytes2 = if use_compressed_round_trip {
        sketch2.serialize_compressed()
    } else {
        sketch2.serialize()
    };
    assert_eq!(
        serialized_bytes,
        serialized_bytes2,
        "Serialized bytes are unstable after round-trip for {}",
        path.display()
    );

    let estimate2 = sketch2.estimate();
    assert_eq!(
        estimate1,
        estimate2,
        "Estimates differ after round-trip for {}",
        path.display()
    );
    bytes.push(0);
    assert_eq!(
        CompactThetaSketch::deserialize(&bytes).unwrap_err().kind(),
        ErrorKind::InvalidData,
    );
}

#[test]
fn test_java_compatibility() {
    let test_cases = [0, 1, 10, 100, 1000, 10_000, 100_000, 1_000_000];

    for n in test_cases {
        let filename = format!("theta_n{}_java.sk", n);
        let path = serialization_test_data("java_generated_files", &filename);
        test_sketch_file(path, n, false);
    }

    let compressed_test_cases = [10, 100, 1000, 10_000, 100_000, 1_000_000];

    for n in compressed_test_cases {
        let filename = format!("theta_compressed_n{}_java.sk", n);
        let path = serialization_test_data("java_generated_files", &filename);
        test_sketch_file(path, n, true);
    }

    let path =
        serialization_test_data("java_generated_files", "theta_non_empty_no_entries_java.sk");
    test_sketch_file(path, 0, false);
}

#[test]
fn test_cpp_compatibility() {
    let test_cases = [0, 1, 10, 100, 1000, 10_000, 100_000, 1_000_000];

    for n in test_cases {
        let filename = format!("theta_n{}_cpp.sk", n);
        let path = serialization_test_data("cpp_generated_files", &filename);
        test_sketch_file(path, n, false);
    }

    let compressed_test_cases = [10, 100, 1000, 10_000, 100_000, 1_000_000];

    for n in compressed_test_cases {
        let filename = format!("theta_compressed_n{}_cpp.sk", n);
        let path = serialization_test_data("cpp_generated_files", &filename);
        test_sketch_file(path, n, true);
    }

    let path = serialization_test_data("cpp_generated_files", "theta_non_empty_no_entries_cpp.sk");
    test_sketch_file(path, 0, false);
}

#[test]
fn test_go_compatibility() {
    let test_cases = [0, 1, 10, 100, 1000, 10_000, 100_000, 1_000_000];

    for n in test_cases {
        let filename = format!("theta_n{n}_go.sk");
        let path = serialization_test_data("go_generated_files", &filename);
        test_sketch_file(path, n, false);
    }

    let compressed_test_cases = [10, 100, 1000, 10_000, 100_000, 1_000_000];

    for n in compressed_test_cases {
        let filename = format!("theta_compressed_n{n}_go.sk");
        let path = serialization_test_data("go_generated_files", &filename);
        test_sketch_file(path, n, true);
    }

    let path = serialization_test_data("go_generated_files", "theta_non_empty_no_entries_go.sk");
    test_sketch_file(path, 0, false);
}

#[test]
fn test_rust_compatibility() {
    for n in [0, 1, 10, 100, 1000, 10_000, 100_000, 1_000_000] {
        let rust_filename = format!("theta_n{n}_rust.sk");
        let rust_path = serialization_test_data("rust_generated_files", &rust_filename);
        let java_filename = format!("theta_n{n}_java.sk");
        let java_path = serialization_test_data("java_generated_files", &java_filename);

        let rust_bytes = fs::read(&rust_path).unwrap();
        let java_bytes = fs::read(&java_path).unwrap();
        if n == 1 {
            // Java sets the optional v3 SINGLE_ITEM flag (0x20) in byte 5; all other header and
            // hash payload bytes match bit-for-bit.
            assert_eq!(rust_bytes.len(), java_bytes.len(), "{rust_filename}");
            assert_eq!(rust_bytes[..5], java_bytes[..5], "{rust_filename}");
            assert_eq!(rust_bytes[5] | 0x20, java_bytes[5], "{rust_filename}");
            assert_eq!(rust_bytes[6..], java_bytes[6..], "{rust_filename}");
        } else {
            assert_eq!(
                rust_bytes, java_bytes,
                "Rust {rust_filename} bytes differ from {java_filename}"
            );
        }
        let sketch = CompactThetaSketch::deserialize(&rust_bytes).unwrap();
        assert_eq!(sketch.is_empty(), n == 0, "{rust_filename}");
        assert_eq!(sketch.serialize(), rust_bytes, "{rust_filename}");

        test_sketch_file(rust_path, n, false);
    }

    for n in [10, 100, 1000, 10_000, 100_000, 1_000_000] {
        let rust_filename = format!("theta_compressed_n{n}_rust.sk");
        let rust_path = serialization_test_data("rust_generated_files", &rust_filename);
        let java_filename = format!("theta_compressed_n{n}_java.sk");
        let java_path = serialization_test_data("java_generated_files", &java_filename);

        let rust_bytes = fs::read(&rust_path).unwrap();
        let java_bytes = fs::read(&java_path).unwrap();
        assert_eq!(
            rust_bytes, java_bytes,
            "Rust {rust_filename} bytes differ from {java_filename}"
        );
        let sketch = CompactThetaSketch::deserialize(&rust_bytes).unwrap();
        assert_eq!(sketch.serialize_compressed(), rust_bytes, "{rust_filename}");

        test_sketch_file(rust_path, n, true);
    }

    let rust_path =
        serialization_test_data("rust_generated_files", "theta_non_empty_no_entries_rust.sk");
    let java_path =
        serialization_test_data("java_generated_files", "theta_non_empty_no_entries_java.sk");
    let rust_bytes = fs::read(&rust_path).unwrap();
    let java_bytes = fs::read(&java_path).unwrap();
    assert_eq!(rust_bytes, java_bytes);

    let sketch = CompactThetaSketch::deserialize(&rust_bytes).unwrap();
    assert!(!sketch.is_empty());
    assert_eq!(sketch.num_retained(), 0);
    assert!(sketch.is_estimation_mode());
    assert_eq!(sketch.serialize(), rust_bytes);
    test_sketch_file(rust_path, 0, false);
}

#[test]
fn empty_sketch_serialization() {
    let expected = fs::read(serialization_test_data(
        "cpp_generated_files",
        "theta_n0_cpp.sk",
    ))
    .unwrap();
    let sketch = ThetaSketchBuilder::default()
        .seed(123)
        .sampling_probability(0.5)
        .build()
        .unwrap()
        .compact(false);
    assert_eq!(sketch.serialize(), expected);
    assert_eq!(sketch.serialize_compressed(), expected);

    let other_seed_hash = ThetaSketchBuilder::default().build().unwrap().seed_hash();
    // v3 and v4 empty inputs; v4 includes a one-byte entry count of zero.
    for mut bytes in [expected, vec![1, 4, 3, 0, 1, 0x1e, 0, 0, 0]] {
        for stored_seed_hash in [0, other_seed_hash] {
            bytes[6..8].copy_from_slice(&stored_seed_hash.to_le_bytes());
            let restored =
                CompactThetaSketch::deserialize_with(&bytes, SeededDeserializer::new(123)).unwrap();
            assert!(restored.is_empty());
            assert_eq!(restored.seed_hash(), sketch.seed_hash());
        }
    }
}

#[test]
fn v3_java_legacy_empty_images() {
    // Java sketches-core 0.9.0 retained the full preamble for sampled empty sketches.
    for flags in [0x1e, 0x0e] {
        let mut bytes = vec![3, 3, 3, 0, 0, flags, 0xcc, 0x93];
        bytes.extend_from_slice(&0_u32.to_le_bytes());
        bytes.extend_from_slice(&1.0_f32.to_le_bytes());
        bytes.extend_from_slice(&0x4000_0000_0000_0000_u64.to_le_bytes());
        assert!(CompactThetaSketch::deserialize(&bytes).unwrap().is_empty());

        bytes[16..24].fill(0);
        let restored = CompactThetaSketch::deserialize(&bytes).unwrap();
        assert!(restored.is_empty());
        assert_eq!(restored.theta(), 1.0);

        let mut wrong_seed = bytes.clone();
        wrong_seed[6] ^= 1;
        let err = CompactThetaSketch::deserialize(&wrong_seed).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);

        let mut two_longs = bytes[..16].to_vec();
        two_longs[0] = 2;
        let err = CompactThetaSketch::deserialize(&two_longs).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);

        bytes.push(0);
        for malformed in [&bytes[..23], &bytes[..25]] {
            let err = CompactThetaSketch::deserialize(malformed).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidData);
        }
        bytes[8] = 1;
        let err = CompactThetaSketch::deserialize(&bytes[..24]).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
    }
}

#[test]
fn non_empty_images_without_entries_preserve_seed_hash() {
    let mut sketch = ThetaSketchBuilder::default()
        .seed(123)
        .sampling_probability(1e-12)
        .build()
        .unwrap();
    sketch.update("apple");
    let compact = sketch.compact(true);
    assert!(!compact.is_empty());
    assert_eq!(compact.num_retained(), 0);

    // v2 and v3 share the count/theta layout for sampled sketches.
    for version in [2, 3] {
        let mut bytes = compact.serialize();
        bytes[1] = version;
        let restored =
            CompactThetaSketch::deserialize_with(&bytes, SeededDeserializer::new(123)).unwrap();
        assert!(!restored.is_empty());
        assert_eq!(restored.theta64(), compact.theta64());
        let err = CompactThetaSketch::deserialize(&bytes).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);

        bytes[6..8].fill(0);
        let err =
            CompactThetaSketch::deserialize_with(&bytes, SeededDeserializer::new(123)).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
    }
}

#[test]
fn malformed_input_is_rejected() {
    let mut sketch = ThetaSketchBuilder::default().lg_k(5).build().unwrap();
    for value in 0..5000 {
        sketch.update(value);
    }
    let bytes = sketch.compact(true).serialize();

    let truncated = &bytes[..bytes.len() - 1];
    let err = CompactThetaSketch::deserialize(truncated).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);

    let err = CompactThetaSketch::deserialize_with(&bytes, SeededDeserializer::new(8)).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);

    let err = CompactThetaSketch::deserialize_with(&bytes, SeededDeserializer::new(ZERO_HASH_SEED))
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);

    let mut wrong_family = bytes.clone();
    wrong_family[2] = 0;
    let err = CompactThetaSketch::deserialize(&wrong_family).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);

    let mut unsupported_version = bytes;
    unsupported_version[1] = 99;
    let err = CompactThetaSketch::deserialize(&unsupported_version).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
}

#[test]
fn uncompressed_hashes_must_be_unique_and_strictly_increasing_when_ordered() {
    let mut sketch = ThetaSketchBuilder::default().build().unwrap();
    sketch.update(1);
    sketch.update(2);

    for mut bytes in [
        serialize_v2_exact(&[1, 2]),
        sketch.compact(true).serialize(),
    ] {
        bytes[16..].rotate_left(8);
        let err = CompactThetaSketch::deserialize(&bytes).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);

        bytes.copy_within(16..24, 24);
        let err = CompactThetaSketch::deserialize(&bytes).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
    }

    let mut unordered = sketch.compact(false).serialize();
    assert_eq!(unordered[5] & 0x10, 0);
    unordered.copy_within(16..24, 24);
    let err = CompactThetaSketch::deserialize(&unordered).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
}

#[test]
fn compressed_hashes_require_ordered_flag_and_positive_deltas() {
    let sketch = CompactThetaSketch::deserialize(&serialize_v2_exact(&[128, 129])).unwrap();
    let mut bytes = sketch.serialize_compressed();
    assert_eq!(bytes[3], 8);
    let payload_offset = 8 + usize::from(bytes[4]);

    let mut duplicate = bytes.clone();
    duplicate[payload_offset + 1] = 0;
    let err = CompactThetaSketch::deserialize(&duplicate).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);

    bytes[5] &= !0x10;
    let err = CompactThetaSketch::deserialize(&bytes).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
}

#[test]
fn compressed_hashes_must_be_nonzero_and_below_theta() {
    for width in [1, 56, 57, 63] {
        for count in [2, 128] {
            let hashes: Vec<u64> = (0..count).map(|i| (1u64 << (width - 1)) + i).collect();
            let sketch = CompactThetaSketch::deserialize(&serialize_v2_exact(&hashes)).unwrap();
            let mut bytes = sketch.serialize_compressed();

            // Add a sampling threshold immediately above the last retained hash.
            bytes[0] = 2;
            bytes.splice(8..8, (hashes.last().unwrap() + 1).to_le_bytes());
            let decoded = CompactThetaSketch::deserialize(&bytes).unwrap();
            assert_eq!(
                decoded.iter().map(|entry| entry.hash()).collect::<Vec<_>>(),
                hashes
            );

            for theta in [hashes[0], hashes[hashes.len() / 2], *hashes.last().unwrap()] {
                bytes[8..16].copy_from_slice(&theta.to_le_bytes());
                let err = CompactThetaSketch::deserialize(&bytes).unwrap_err();
                assert_eq!(err.kind(), ErrorKind::InvalidData);
            }

            let payload_offset = 16 + usize::from(bytes[4]);
            bytes[payload_offset..].fill(0);
            let err = CompactThetaSketch::deserialize(&bytes).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidData);
        }
    }
}

#[test]
fn declared_entry_payload_is_checked_before_allocating() {
    let mut uncompressed = serialize_v2_exact(&[1]);
    uncompressed[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(CompactThetaSketch::deserialize(&uncompressed).is_err());

    let mut sketch = ThetaSketchBuilder::default().lg_k(5).build().unwrap();
    for value in 0..5000 {
        sketch.update(value);
    }
    let compressed = sketch.compact(true).serialize_compressed();

    let mut invalid_entry_width = compressed.clone();
    invalid_entry_width[3] = 64;
    assert!(CompactThetaSketch::deserialize(&invalid_entry_width).is_err());

    let mut oversized_entry_count = compressed;
    let count_offset = usize::from(oversized_entry_count[0]) * size_of::<u64>();
    oversized_entry_count[4] = 4;
    oversized_entry_count[count_offset..count_offset + size_of::<u32>()].fill(u8::MAX);
    assert!(CompactThetaSketch::deserialize(&oversized_entry_count).is_err());
}

#[test]
fn test_v2_exact_non_empty_compatibility() {
    let entries = [1, 7, 42];
    let sketch = CompactThetaSketch::deserialize(&serialize_v2_exact(&entries)).unwrap();

    assert!(!sketch.is_empty());
    assert!(!sketch.is_estimation_mode());
    assert!(sketch.is_ordered());
    assert_eq!(sketch.num_retained(), entries.len());
    assert_eq!(sketch.estimate(), entries.len() as f64);
    assert_eq!(sketch.lower_bound(NumStdDev::One), entries.len() as f64);
    assert_eq!(sketch.upper_bound(NumStdDev::One), entries.len() as f64);
    assert_eq!(
        sketch.iter().map(|entry| entry.hash()).collect::<Vec<_>>(),
        entries
    );

    let restored = CompactThetaSketch::deserialize(&sketch.serialize()).unwrap();
    assert!(!restored.is_empty());
    assert_eq!(restored.num_retained(), entries.len());
    assert_eq!(restored.estimate(), entries.len() as f64);
}

#[test]
fn test_v2_java_empty_layouts() {
    let expected_seed_hash = ThetaSketchBuilder::default()
        .seed(123)
        .build()
        .unwrap()
        .seed_hash();
    let other_seed_hash = ThetaSketchBuilder::default().build().unwrap().seed_hash();

    // Port of datasketches-java 8.0.0 ForwardCompatibilityTest's
    // checkSerVer2_{1,2,3}PreLong[s]_Empty: https://github.com/apache/datasketches-java/blob/8.0.0/src/test/java/org/apache/datasketches/theta/ForwardCompatibilityTest.java#L90-L137
    for pre_longs in [1, 2, 3] {
        let mut bytes = serialize_v2_exact(&[]);
        bytes[0] = pre_longs;
        bytes[5] = 0x0e; // datasketches-java's v2 empty flags.
        bytes.resize(pre_longs as usize * 8, 0);
        if pre_longs == 3 {
            bytes[16..24].copy_from_slice(&(i64::MAX as u64).to_le_bytes());
        }

        for stored_seed_hash in [0, other_seed_hash] {
            bytes[6..8].copy_from_slice(&stored_seed_hash.to_le_bytes());
            let sketch =
                CompactThetaSketch::deserialize_with(&bytes, SeededDeserializer::new(123)).unwrap();
            assert!(sketch.is_empty());
            assert_eq!(sketch.seed_hash(), expected_seed_hash);
        }
    }
}

#[test]
fn union_serialization_matches_compact_result() {
    for (rows, probability, mixed_precision) in [
        (0, 1.0, false),
        (1, 1.0, false),
        (12, 1.0, false),
        (40, 1.0, false),
        (64, 0.5, false),
        (64, 1e-12, false),
        (64, 1.0, true),
    ] {
        let seed = 123;
        let mut input = ThetaSketchBuilder::default()
            .lg_k(8)
            .seed(seed)
            .sampling_probability(probability)
            .build()
            .unwrap();
        for value in 0..rows {
            input.update(value);
        }
        let mut union = ThetaUnionBuilder::default()
            .lg_k(5)
            .seed(seed)
            .build()
            .unwrap();
        for ordered in [false, true] {
            assert_eq!(
                union.serialize(ordered),
                union.to_sketch(ordered).serialize()
            );
        }
        union.update(&input).unwrap();
        if mixed_precision {
            let mut other = ThetaSketchBuilder::default()
                .lg_k(5)
                .seed(seed)
                .build()
                .unwrap();
            for value in 32..96 {
                other.update(value);
            }
            union.update(&other.compact(true)).unwrap();
        }

        for ordered in [false, true] {
            let bytes = union.serialize(ordered);
            assert_eq!(
                bytes,
                union.to_sketch(ordered).serialize(),
                "rows={rows}, probability={probability}, mixed={mixed_precision}, ordered={ordered}",
            );
            let restored =
                CompactThetaSketch::deserialize_with(&bytes, SeededDeserializer::new(seed))
                    .unwrap();
            assert_eq!(restored.serialize(), bytes);
        }
        union.reset();
        for ordered in [false, true] {
            assert_eq!(
                union.serialize(ordered),
                union.to_sketch(ordered).serialize()
            );
        }
    }
}

#[test]
fn union_compressed_serialization_matches_compact_result() {
    for (lg_k, rows, probability, mixed_precision) in [
        (5, 0, 1.0, false),
        (5, 1, 1.0, false),
        (5, 12, 1.0, false),
        (5, 40, 1.0, false),
        (5, 64, 0.5, false),
        (5, 64, 1e-12, false),
        (5, 64, 1.0, true),
        (8, 5_000, 1.0, false),
    ] {
        let seed = 123;
        let mut input = ThetaSketchBuilder::default()
            .lg_k(8)
            .seed(seed)
            .sampling_probability(probability)
            .build()
            .unwrap();
        for value in 0..rows {
            input.update(value);
        }
        let mut union = ThetaUnionBuilder::default()
            .lg_k(lg_k)
            .seed(seed)
            .build()
            .unwrap();

        let empty_compressed = union.serialize_compressed();
        assert_eq!(
            empty_compressed,
            union.to_sketch(true).serialize_compressed()
        );
        assert_eq!(empty_compressed, union.serialize(true));
        assert_eq!(empty_compressed[1], 3);

        union.update(&input).unwrap();
        if mixed_precision {
            let mut other = ThetaSketchBuilder::default()
                .lg_k(5)
                .seed(seed)
                .build()
                .unwrap();
            for value in 32..96 {
                other.update(value);
            }
            union.update(&other.compact(true)).unwrap();
        }

        let compressed = union.serialize_compressed();
        let expected_sketch = union.to_sketch(true);
        assert_eq!(
            compressed,
            expected_sketch.serialize_compressed(),
            "lg_k={lg_k}, rows={rows}, probability={probability}, mixed={mixed_precision}",
        );

        let num_retained = expected_sketch.num_retained();
        if num_retained == 0 || (num_retained == 1 && !expected_sketch.is_estimation_mode()) {
            assert_eq!(compressed[1], 3);
            assert_eq!(compressed, union.serialize(true));
        } else {
            assert_eq!(compressed[1], 4);
            assert!(compressed.len() <= union.serialize(true).len());
        }

        let restored =
            CompactThetaSketch::deserialize_with(&compressed, SeededDeserializer::new(seed))
                .unwrap();
        assert_eq!(restored.is_empty(), expected_sketch.is_empty());
        assert_eq!(
            restored.is_estimation_mode(),
            expected_sketch.is_estimation_mode()
        );
        assert_eq!(restored.is_ordered(), expected_sketch.is_ordered());
        assert_eq!(restored.theta(), expected_sketch.theta());
        assert_eq!(restored.estimate(), expected_sketch.estimate());
        assert_eq!(
            restored
                .iter()
                .map(|entry| entry.hash())
                .collect::<Vec<_>>(),
            expected_sketch
                .iter()
                .map(|entry| entry.hash())
                .collect::<Vec<_>>(),
        );
        assert_eq!(restored.serialize_compressed(), compressed);

        union.reset();
        assert_eq!(
            union.serialize_compressed(),
            union.to_sketch(true).serialize_compressed()
        );
    }
}

#[test]
fn deserialize_frame_returns_remainder_and_rejects_invalid_data() {
    let mut sketch = ThetaSketchBuilder::default().build().unwrap();
    for i in 0..32 {
        sketch.update(i);
    }
    let first = sketch.compact(true).serialize_compressed();
    let mut seeded = ThetaSketchBuilder::default().seed(123).build().unwrap();
    seeded.update(7);
    let second = seeded.compact(true).serialize();
    let (decoded_first, decoded_second) = assert_deserialize_frames(
        &first,
        &second,
        CompactThetaSketch::deserialize_frame,
        |bytes| CompactThetaSketch::deserialize_frame_with(bytes, SeededDeserializer::new(123)),
    );
    assert_eq!(decoded_first.num_retained(), 32);
    assert_eq!(decoded_second.num_retained(), 1);

    let mut invalid_preamble = first.clone();
    invalid_preamble[0] = 3;
    invalid_preamble.splice(8..8, i64::MAX.to_le_bytes());
    let mut invalid_empty = first;
    invalid_empty[5] |= 1 << 2;
    for bytes in [invalid_preamble, invalid_empty] {
        let err = CompactThetaSketch::deserialize_frame(&bytes).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
    }
}
