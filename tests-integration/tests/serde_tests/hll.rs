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

use datasketches::common::NumStdDev;
use datasketches::error::ErrorKind;
use datasketches::hash::value::natural_extend;
use datasketches::hll::HllSketch;
use datasketches::hll::HllType;
use datasketches::hll::HllUnion;
use googletest::assert_that;
use googletest::prelude::all;
use googletest::prelude::ge;
use googletest::prelude::le;
use googletest::prelude::lt;
use googletest::prelude::near;
use tests_integration::HLL_TYPES;
use tests_integration::assert_hll_sketches_eq;

use crate::assert_deserialize_frames;
use crate::serialization_test_data;

#[test]
fn union_serialization_preserves_result_and_subsequent_updates() {
    for hll_type in HLL_TYPES {
        for count in [0, 4, 100, 10_000_u64] {
            let mut source = HllSketch::new(12, hll_type).unwrap();
            for value in 0..count {
                source.update(value);
            }
            for lg_max_k in [8, 12, 14] {
                let mut union = HllUnion::new(lg_max_k).unwrap();
                union.update(&source);
                let bytes = union.serialize(HllType::Hll8);
                assert_eq!(bytes, union.to_sketch(HllType::Hll8).serialize());

                let mut restored = HllSketch::deserialize(&bytes).unwrap();
                assert_eq!(restored.target_type(), HllType::Hll8);
                assert_eq!(restored.lg_config_k(), union.lg_config_k());
                assert_eq!(restored.estimate(), union.estimate());

                for value in count..count + 1_000 {
                    union.update_value(value);
                    restored.update(value);
                }
                assert_hll_sketches_eq(
                    &union.to_sketch(HllType::Hll8),
                    &restored,
                    &format!("hll_type={hll_type:?}, count={count}, lg_max_k={lg_max_k}"),
                );

                union.reset();
                for target_type in HLL_TYPES {
                    let empty = HllSketch::deserialize(&union.serialize(target_type)).unwrap();
                    assert!(empty.is_empty());
                    assert_eq!(empty.target_type(), target_type);
                    assert_eq!(empty.lg_config_k(), lg_max_k);
                }
            }
        }
    }
}

fn assert_union_matches_sketch(
    union: &HllUnion,
    target_type: HllType,
    check_bytes_when_single_aux: bool,
) {
    let bytes = union.serialize(target_type);
    let expected = union.to_sketch(target_type);
    if check_bytes_when_single_aux {
        let dense_offset = 40 + (1usize << (union.lg_config_k() - 1));
        let single_or_no_aux =
            target_type != HllType::Hll4 || bytes.len() <= dense_offset + size_of::<u32>();
        if single_or_no_aux {
            assert_eq!(
                bytes,
                expected.serialize(),
                "byte mismatch for target_type={target_type:?}, lg_k={}",
                union.lg_config_k()
            );
        }
    }

    let restored = HllSketch::deserialize(&bytes).unwrap();
    assert_eq!(restored.target_type(), target_type);
    assert_eq!(restored.lg_config_k(), expected.lg_config_k());
    assert_eq!(restored.is_empty(), expected.is_empty());
    assert_hll_sketches_eq(
        &restored,
        &expected,
        &format!("target_type={target_type:?}, lg_k={}", union.lg_config_k()),
    );
    assert_eq!(restored.estimate(), expected.estimate());
    assert_eq!(restored.composite_estimate(), expected.composite_estimate());
    assert_eq!(restored.estimate(), union.estimate());
    assert_eq!(restored.composite_estimate(), union.composite_estimate());
    for num_std_dev in [NumStdDev::One, NumStdDev::Two, NumStdDev::Three] {
        assert_eq!(
            restored.lower_bound(num_std_dev),
            expected.lower_bound(num_std_dev)
        );
        assert_eq!(
            restored.upper_bound(num_std_dev),
            expected.upper_bound(num_std_dev)
        );
        assert_eq!(
            restored.lower_bound(num_std_dev),
            union.lower_bound(num_std_dev)
        );
        assert_eq!(
            restored.upper_bound(num_std_dev),
            union.upper_bound(num_std_dev)
        );
    }
}

#[test]
fn union_serialization_handles_all_modes_and_target_types() {
    for count in [0, 4, 100, 10_000_u64] {
        let mut union = HllUnion::new(12).unwrap();
        for value in 0..count {
            union.update_value(value);
        }
        for target_type in HLL_TYPES {
            assert_union_matches_sketch(&union, target_type, true);
        }
    }
}

#[test]
fn union_serialization_cold_and_warm_composite_states_match() {
    let build_composite_union = || {
        let mut union = HllUnion::new(12).unwrap();
        for (start, end) in [(0_u64, 3_000), (3_000, 6_000)] {
            let mut sketch = HllSketch::new(12, HllType::Hll8).unwrap();
            for value in start..end {
                sketch.update(value);
            }
            union.update(&sketch);
        }
        union
    };

    for target_type in HLL_TYPES {
        // Cold: serialize before calling any estimate or to_sketch on this union.
        let cold_union = build_composite_union();
        let cold_bytes = cold_union.serialize(target_type);

        // Warm: populate lazy estimator cache before serializing.
        let warm_union = build_composite_union();
        let _ = warm_union.composite_estimate();
        let warm_bytes = warm_union.serialize(target_type);

        assert_eq!(cold_bytes, warm_bytes);
        assert_union_matches_sketch(&cold_union, target_type, true);
    }
}

#[test]
fn union_serialization_handles_downsampled_unions() {
    // Single-sketch downsample keeps HIP mode.
    let mut wide = HllSketch::new(14, HllType::Hll8).unwrap();
    for value in 0..10_000_u64 {
        wide.update(value);
    }
    let mut hip_downsampled = HllUnion::new(10).unwrap();
    hip_downsampled.update(&wide);
    assert_eq!(hip_downsampled.lg_config_k(), 10);
    for target_type in HLL_TYPES {
        assert_union_matches_sketch(&hip_downsampled, target_type, true);
    }

    // Multi-sketch downsample merges into dense OOO Array8 at the smaller lg_k.
    let mut narrow = HllSketch::new(8, HllType::Hll4).unwrap();
    for value in 10_000..15_000_u64 {
        narrow.update(value);
    }
    let mut ooo_downsampled = HllUnion::new(12).unwrap();
    ooo_downsampled.update(&wide);
    ooo_downsampled.update(&narrow);
    assert_eq!(ooo_downsampled.lg_config_k(), 8);
    for target_type in HLL_TYPES {
        assert_union_matches_sketch(&ooo_downsampled, target_type, true);
    }
}

#[test]
fn union_serialization_hll4_handles_shifted_cur_min_and_multi_aux() {
    // Keys verified at lg_k = 4 to hit distinct slots with register value >= 22.
    const HIGH_VALUE_KEYS: [u64; 4] = [503_824, 2_048_382, 2_144_141, 9_410_086];

    let mut direct_union = HllUnion::new(4).unwrap();
    for value in 0..200_u64 {
        direct_union.update_value(value);
    }
    for value in HIGH_VALUE_KEYS {
        direct_union.update_value(value);
    }

    let mut merged_left = HllSketch::new(4, HllType::Hll8).unwrap();
    for value in 0..200_u64 {
        merged_left.update(value);
    }
    let mut merged_right = HllSketch::new(4, HllType::Hll8).unwrap();
    for value in HIGH_VALUE_KEYS {
        merged_right.update(value);
    }
    let mut merged_union = HllUnion::new(4).unwrap();
    merged_union.update(&merged_left);
    merged_union.update(&merged_right);

    for union in [&direct_union, &merged_union] {
        let hll4_bytes = union.serialize(HllType::Hll4);
        let expected_hll4_bytes = union.to_sketch(HllType::Hll4).serialize();
        let dense_end = 40 + (1usize << (4 - 1));
        assert!(hll4_bytes[6] > 0, "expected shifted cur_min > 0");
        assert!(
            (hll4_bytes.len() - dense_end) / size_of::<u32>() >= 2,
            "expected at least 2 aux exceptions"
        );
        // Preamble and packed nibbles must match bit-for-bit; only aux coupon order may differ.
        assert_eq!(hll4_bytes[..dense_end], expected_hll4_bytes[..dense_end]);
        assert_eq!(hll4_bytes.len(), expected_hll4_bytes.len());

        for target_type in HLL_TYPES {
            assert_union_matches_sketch(union, target_type, target_type != HllType::Hll4);
        }
    }
}

fn test_sketch_file(path: PathBuf, expected_cardinality: usize, expected_lg_k: u8) {
    let expected = expected_cardinality as f64;

    let mut bytes = fs::read(&path).unwrap();
    let sketch1 = HllSketch::deserialize(&bytes).unwrap();
    let estimate1 = sketch1.estimate();

    assert_eq!(
        sketch1.lg_config_k(),
        expected_lg_k,
        "Wrong lg_config_k in {}",
        path.display()
    );

    // Check cardinality estimate with error bounds
    // For lg_k=12, theoretical RSE ≈ 1.625%, but we use 2% margin to account for:
    // * Small sample sizes (especially n < 100)
    // * Out-of-order mode (composite estimator)
    // * Variation across implementations
    if expected > 0.0 {
        let error_margin = 0.02; // 2% error margin
        let lower_bound = expected * (1.0 - error_margin);
        let upper_bound = expected * (1.0 + error_margin);

        assert_that!(
            estimate1,
            all!(ge(lower_bound), le(upper_bound)),
            "path: {}",
            path.display()
        );
    } else {
        // For n=0, estimate should be very close to 0
        assert_that!(estimate1, lt(1.0), "path: {}", path.display());
    }

    // Serialize and deserialize again to test round-trip
    let serialized_bytes = sketch1.serialize();
    let sketch2 = HllSketch::deserialize(&serialized_bytes).unwrap_or_else(|err| {
        panic!(
            "Deserialization failed after round-trip for {}: {}",
            path.display(),
            err
        )
    });

    // Check that both sketches are functionally equivalent
    assert_eq!(
        sketch1.lg_config_k(),
        sketch2.lg_config_k(),
        "lg_config_k mismatch after round-trip for {}",
        path.display()
    );

    // Check that the sketches are functionally equal
    assert_hll_sketches_eq(
        &sketch1,
        &sketch2,
        &format!(
            "Sketches are not equal after round-trip for {}",
            path.display()
        ),
    );

    // Verify estimates match after round-trip
    let estimate2 = sketch2.estimate();
    assert_eq!(
        estimate1,
        estimate2,
        "Estimates differ after round-trip for {}",
        path.display()
    );
    bytes.push(0);
    assert_eq!(
        HllSketch::deserialize(&bytes).unwrap_err().kind(),
        ErrorKind::InvalidData,
    );
}

/// Reproducer for https://github.com/apache/datasketches-rust/issues/115
///
/// A compact-serialized List has no trailing COUPON_EMPTY (0) sentinels. Before the fix, update()
/// would scan the fully-packed array, find no empty slot, and silently drop the new value.
#[test]
fn test_update_after_deserialize_list_mode() {
    const LG_K: u8 = 11;
    for hll_type in HLL_TYPES {
        let mut sketch = HllSketch::new(LG_K, hll_type).unwrap();
        sketch.update(1u64);

        // Round-trip through serialization (compact format, List mode)
        let bytes = sketch.serialize();
        let mut sketch = HllSketch::deserialize(&bytes).unwrap();

        // This update was silently dropped before the fix
        sketch.update(2u64);

        let est = sketch.estimate();
        assert_that!(est, near(2.0, 0.1), "hll_type: {hll_type:?}");
    }
}

#[test]
fn coupon_mode_sizes_are_validated_before_allocating() {
    let mut list = HllSketch::new(12, HllType::Hll8).unwrap();
    list.update(1_u64);
    let mut invalid_list_size = list.serialize();
    invalid_list_size[4] = u8::MAX;
    assert!(HllSketch::deserialize(&invalid_list_size).is_err());

    let mut invalid_list_count = list.serialize();
    invalid_list_count[6] = u8::MAX;
    assert!(HllSketch::deserialize(&invalid_list_count).is_err());

    let mut set = HllSketch::new(12, HllType::Hll8).unwrap();
    for value in 0..10 {
        set.update(value);
    }
    let mut invalid_set_size = set.serialize();
    invalid_set_size[4] = u8::MAX;
    assert!(HllSketch::deserialize(&invalid_set_size).is_err());

    let mut invalid_set_count = set.serialize();
    invalid_set_count[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(HllSketch::deserialize(&invalid_set_count).is_err());
}

#[test]
fn hll_mode_round_trip_preserves_registers_and_rejects_truncation() {
    for hll_type in HLL_TYPES {
        let mut sketch = HllSketch::new(12, hll_type).unwrap();
        for value in 0..10_000 {
            sketch.update(value);
        }

        let bytes = sketch.serialize();
        let restored = HllSketch::deserialize(&bytes).unwrap();
        assert_hll_sketches_eq(&restored, &sketch, &format!("hll_type: {hll_type:?}"));
        assert!(HllSketch::deserialize(&bytes[..bytes.len() - 1]).is_err());
    }
}

#[test]
fn hll8_restores_legacy_union_with_a_positive_minimum() {
    // Java 9.0.0, lg_k = 4. Union the long values 611..619 (exclusive) and
    // [0, 3, 8, 11, 14, 25, 36, 42], then update the HLL_8 result with 2L.
    // The header still counts 16 registers at 1 after one of them rose to 3.
    let image = [
        10, 1, 7, 4, 0, 16, 1, 10, 0, 0, 0, 0, 0, 0, 0, 64, 0, 0, 0, 0, 0, 128, 30, 64, 0, 0, 0, 0,
        0, 0, 0, 0, 16, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 1, 1, 3, 1, 1, 1, 1, 1, 1, 1, 1, 1,
    ];
    let sketch = HllSketch::deserialize(&image).unwrap();
    assert!(!sketch.is_empty());
    assert_eq!(sketch.lower_bound(NumStdDev::Three), 16.0);
}

#[test]
fn hll8_rebuilds_stale_union_header_from_registers() {
    // Java main at 21c257b: a `HllUnion` with lg_k = 5 in a writable `MemorySegment`, updated with
    // four HLL_8 sketches of the long values 0..16, 16..32, 32..48, and 48..64 (exclusive). These
    // are the bytes of the segment. Flag 32 says that the header is out of date: it counts 21 zero
    // registers instead of 3, and its KxQ is stale too.
    let image = [
        10, 1, 7, 5, 0, 48, 0, 10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 96, 56, 64, 0, 0, 0, 0,
        0, 0, 0, 0, 21, 0, 0, 0, 0, 0, 0, 0, 0, 2, 1, 7, 1, 2, 3, 5, 1, 0, 5, 1, 1, 2, 7, 4, 4, 1,
        1, 1, 3, 2, 1, 6, 3, 3, 1, 2, 2, 0, 6, 1,
    ];
    let sketch = HllSketch::deserialize(&image).unwrap();

    // Expected values are from `HllSketch.heapify` of the same bytes in Java.
    assert_that!(sketch.estimate(), near(63.552940904428965, 1e-9));
    assert_that!(
        sketch.lower_bound(NumStdDev::One),
        near(53.77560309391477, 1e-9)
    );
    assert_that!(
        sketch.upper_bound(NumStdDev::One),
        near(77.72463808833722, 1e-9)
    );

    let bytes = sketch.serialize();
    assert_eq!(bytes[5] & 32, 0);
    assert_eq!(bytes[32..36], 3_u32.to_le_bytes());
    assert_eq!(bytes[40..], image[40..]);
}

#[test]
fn rebuild_flag_only_applies_to_hll8() {
    for hll_type in HLL_TYPES {
        let mut sketch = HllSketch::new(8, hll_type).unwrap();
        for value in 0..100 {
            sketch.update(value);
        }
        let valid = sketch.serialize();

        let mut flagged = valid.clone();
        flagged[5] |= 32;
        assert_eq!(
            HllSketch::deserialize(&flagged).unwrap().serialize(),
            valid,
            "{hll_type:?}"
        );

        // KxQ0 and the count as in an empty sketch.
        flagged[16..24].copy_from_slice(&256_f64.to_le_bytes());
        flagged[32..36].copy_from_slice(&256_u32.to_le_bytes());
        let decoded = HllSketch::deserialize(&flagged);
        if hll_type == HllType::Hll8 {
            assert_eq!(decoded.unwrap().serialize(), valid);
        } else {
            assert_eq!(
                decoded.unwrap_err().kind(),
                ErrorKind::InvalidData,
                "{hll_type:?}"
            );
        }
    }
}

#[test]
fn hll_header_count_must_match_registers() {
    for hll_type in HLL_TYPES {
        for count in [100, 10_000] {
            let mut sketch = HllSketch::new(8, hll_type).unwrap();
            for value in 0..count {
                sketch.update(value);
            }
            let valid = sketch.serialize();
            let stored = u32::from_le_bytes(valid[32..36].try_into().unwrap());
            for bad in [0, stored.wrapping_sub(1), stored + 1, 256] {
                if bad == stored {
                    continue;
                }
                let mut image = valid.clone();
                image[32..36].copy_from_slice(&bad.to_le_bytes());
                let error = HllSketch::deserialize(&image).unwrap_err();
                assert_eq!(
                    error.kind(),
                    ErrorKind::InvalidData,
                    "{hll_type:?}, count={count}, bad={bad}"
                );
            }

            // Older HLL6 and HLL8 union results can have a positive minimum with a stale count.
            // That is only possible if no register is zero.
            if hll_type != HllType::Hll4 {
                let mut legacy = valid.clone();
                legacy[6] = 1;
                legacy[32..36].copy_from_slice(&7_u32.to_le_bytes());
                let decoded = HllSketch::deserialize(&legacy);
                if stored == 0 {
                    assert_eq!(decoded.unwrap().serialize(), valid, "{hll_type:?}");
                } else {
                    assert_eq!(decoded.unwrap_err().kind(), ErrorKind::InvalidData);
                }
            }
        }
    }

    // The minimum of an HLL4 image is its smallest register, so its count cannot be zero.
    let mut no_minimum = HllSketch::new(4, HllType::Hll4).unwrap();
    for value in 0..100 {
        no_minimum.update(value);
    }
    let mut image = no_minimum.serialize();
    image[32..36].copy_from_slice(&0_u32.to_le_bytes());
    image[40..48].fill(0x11);
    let error = HllSketch::deserialize(&image).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

#[test]
fn hll8_rejects_register_values_above_63() {
    let mut sketch = HllSketch::new(9, HllType::Hll8).unwrap();
    for value in 0..100 {
        sketch.update(value);
    }
    let mut bytes = sketch.serialize();
    *bytes.last_mut().unwrap() = 64;
    let error = HllSketch::deserialize(&bytes).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

#[test]
fn hll4_updatable_aux_table_matches_compact_image() {
    let path = serialization_test_data("java_generated_files", "hll4_n100000_java.sk");
    let compact = fs::read(path).unwrap();
    let lg_k = compact[3];
    let lg_arr = compact[4];
    let aux_count = u32::from_le_bytes(compact[36..40].try_into().unwrap()) as usize;
    let aux_start = 40 + (1usize << lg_k) / 2;
    assert!(aux_count > 0);

    let mut invalid = compact.clone();
    invalid[4] = 0;
    invalid[5] &= !8;
    let err = HllSketch::deserialize(&invalid).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);

    let mut aux_table = vec![0_u32; 1usize << lg_arr];
    let table_mask = aux_table.len() as u32 - 1;
    for bytes in compact[aux_start..aux_start + aux_count * size_of::<u32>()].chunks_exact(4) {
        let coupon = u32::from_le_bytes(bytes.try_into().unwrap());
        let slot = coupon & ((1_u32 << 26) - 1);
        let stride = (slot >> lg_arr) | 1;
        let mut probe = slot & table_mask;
        while aux_table[probe as usize] != 0 {
            probe = (probe + stride) & table_mask;
        }
        aux_table[probe as usize] = coupon;
    }

    let mut updatable = compact[..aux_start].to_vec();
    updatable[5] &= !8; // clear the compact flag
    for coupon in aux_table {
        updatable.extend_from_slice(&coupon.to_le_bytes());
    }

    assert_hll_sketches_eq(
        &HllSketch::deserialize(&updatable).unwrap(),
        &HllSketch::deserialize(&compact).unwrap(),
        "updatable vs compact HLL4",
    );
}

#[test]
fn test_serialized_bytes_match_reference_files_for_coupon_modes() {
    fn serialized_mode_name(bytes: &[u8]) -> &'static str {
        // The HLL preamble stores current mode in the low two bits of byte 7.
        match bytes[7] & 0x3 {
            0 => "List",
            1 => "Set",
            2 => "HLL",
            _ => "unknown",
        }
    }

    for (hll_type, type_name) in [
        (HllType::Hll4, "hll4"),
        (HllType::Hll6, "hll6"),
        (HllType::Hll8, "hll8"),
    ] {
        for (n, mode) in [(0_u32, "List"), (1, "List"), (10, "Set"), (100, "Set")] {
            // Fixture generators use lg_k 12 and update the sketch with 0..n.
            let mut sketch = HllSketch::new(12, hll_type).unwrap();
            for value in 0..n {
                sketch.update(natural_extend::from_u32(value));
            }

            let bytes = sketch.serialize();
            assert_eq!(
                serialized_mode_name(&bytes),
                mode,
                "Rust {type_name} n{n} should serialize in {mode} mode"
            );

            for (dir, suffix) in [
                ("java_generated_files", "java"),
                ("cpp_generated_files", "cpp"),
                ("go_generated_files", "go"),
            ] {
                let filename = format!("{type_name}_n{n}_{suffix}.sk");
                let path = serialization_test_data(dir, &filename);
                let expected = fs::read(&path).unwrap();
                assert_eq!(
                    serialized_mode_name(&expected),
                    mode,
                    "{} should be a {mode} mode fixture",
                    path.display()
                );
                assert_eq!(
                    bytes,
                    expected,
                    "Rust {type_name} n{n} {mode} bytes must match {}",
                    path.display()
                );
            }
        }
    }
}

#[test]
fn test_java_hll4_compatibility() {
    let test_cases = [0, 1, 10, 100, 1000, 10000, 100000, 1000000];

    for n in test_cases {
        let filename = format!("hll4_n{}_java.sk", n);
        let path = serialization_test_data("java_generated_files", &filename);
        test_sketch_file(path, n, 12);
    }
}

#[test]
fn test_java_hll6_compatibility() {
    let test_cases = [0, 1, 10, 100, 1000, 10000, 100000, 1000000];

    for n in test_cases {
        let filename = format!("hll6_n{}_java.sk", n);
        let path = serialization_test_data("java_generated_files", &filename);
        test_sketch_file(path, n, 12);
    }
}

#[test]
fn test_java_hll8_compatibility() {
    let test_cases = [0, 1, 10, 100, 1000, 10000, 100000, 1000000];

    for n in test_cases {
        let filename = format!("hll8_n{}_java.sk", n);
        let path = serialization_test_data("java_generated_files", &filename);
        test_sketch_file(path, n, 12);
    }
}

#[test]
fn test_java_hll_union_compatibility() {
    for (type_name, expected_type) in [
        ("hll4", HllType::Hll4),
        ("hll6", HllType::Hll6),
        ("hll8", HllType::Hll8),
    ] {
        let compact_name = format!("{type_name}_union_java.sk");
        let compact_path = serialization_test_data("java_generated_files", &compact_name);
        let compact_bytes = fs::read(&compact_path).unwrap();
        assert_ne!(compact_bytes[5] & 0x08, 0, "{compact_name}");

        let rust_name = format!("{type_name}_union_rust.sk");
        let rust_bytes =
            fs::read(serialization_test_data("rust_generated_files", &rust_name)).unwrap();
        assert_eq!(compact_bytes, rust_bytes, "{compact_name}");

        let compact_sketch = HllSketch::deserialize(&compact_bytes).unwrap();
        assert_eq!(compact_sketch.lg_config_k(), 12, "{compact_name}");
        assert_eq!(
            compact_sketch.target_type(),
            expected_type,
            "{compact_name}"
        );
        assert!(!compact_sketch.is_empty(), "{compact_name}");
        test_sketch_file(compact_path, 6000, 12);

        let upd_name = format!("{type_name}_unionupd_java.sk");
        let upd_path = serialization_test_data("java_generated_files", &upd_name);
        let mut upd_bytes = fs::read(&upd_path).unwrap();
        assert_eq!(upd_bytes[5] & 0x08, 0, "{upd_name}");

        let upd_sketch = HllSketch::deserialize(&upd_bytes).unwrap();
        assert_eq!(upd_sketch.lg_config_k(), 12, "{upd_name}");
        assert_eq!(upd_sketch.target_type(), expected_type, "{upd_name}");
        assert!(!upd_sketch.is_empty(), "{upd_name}");
        assert_hll_sketches_eq(&upd_sketch, &compact_sketch, &upd_name);
        assert_eq!(
            upd_sketch.estimate(),
            compact_sketch.estimate(),
            "{upd_name}"
        );
        assert_eq!(
            upd_sketch.composite_estimate(),
            compact_sketch.composite_estimate(),
            "{upd_name}"
        );
        test_sketch_file(upd_path, 6000, 12);

        if expected_type == HllType::Hll4 {
            // The empty auxiliary table still occupies reserved slots in this image.
            assert_eq!(
                HllSketch::deserialize(&upd_bytes[..upd_bytes.len() - 1])
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidData
            );

            let lg_k = upd_bytes[3];
            let aux_start = 40 + (1usize << lg_k) / 2;
            assert_eq!(&upd_bytes[36..40], &0_u32.to_le_bytes());

            upd_bytes[aux_start] = 1;
            let err = HllSketch::deserialize(&upd_bytes).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidData);

            upd_bytes[aux_start] = 0;
            upd_bytes[4] = lg_k + 1;
            upd_bytes.resize(aux_start + (1usize << upd_bytes[4]) * size_of::<u32>(), 0);
            let enlarged = HllSketch::deserialize(&upd_bytes).unwrap();
            assert_hll_sketches_eq(&enlarged, &compact_sketch, &upd_name);

            upd_bytes[4] = lg_k + 2;
            upd_bytes.resize(aux_start + (1usize << upd_bytes[4]) * size_of::<u32>(), 0);
            let err = HllSketch::deserialize(&upd_bytes).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidData);
        }
    }
}

#[test]
fn test_cpp_hll4_compatibility() {
    let test_cases = [0, 1, 10, 100, 1000, 10000, 100000, 1000000];

    for n in test_cases {
        let filename = format!("hll4_n{}_cpp.sk", n);
        let path = serialization_test_data("cpp_generated_files", &filename);
        test_sketch_file(path, n, 12);
    }
}

#[test]
fn test_cpp_hll6_compatibility() {
    let test_cases = [0, 1, 10, 100, 1000, 10000, 100000, 1000000];

    for n in test_cases {
        let filename = format!("hll6_n{}_cpp.sk", n);
        let path = serialization_test_data("cpp_generated_files", &filename);
        test_sketch_file(path, n, 12);
    }
}

#[test]
fn test_cpp_hll8_compatibility() {
    let test_cases = [0, 1, 10, 100, 1000, 10000, 100000, 1000000];

    for n in test_cases {
        let filename = format!("hll8_n{}_cpp.sk", n);
        let path = serialization_test_data("cpp_generated_files", &filename);
        test_sketch_file(path, n, 12);
    }
}

#[test]
fn test_go_hll4_compatibility() {
    let test_cases = [0, 1, 10, 100, 1000, 10000, 100000, 1000000];

    for n in test_cases {
        let filename = format!("hll4_n{n}_go.sk");
        let path = serialization_test_data("go_generated_files", &filename);
        test_sketch_file(path, n, 12);
    }
}

#[test]
fn test_go_hll6_compatibility() {
    let test_cases = [0, 1, 10, 100, 1000, 10000, 100000, 1000000];

    for n in test_cases {
        let filename = format!("hll6_n{n}_go.sk");
        let path = serialization_test_data("go_generated_files", &filename);
        test_sketch_file(path, n, 12);
    }
}

#[test]
fn test_go_hll8_compatibility() {
    let test_cases = [0, 1, 10, 100, 1000, 10000, 100000, 1000000];

    for n in test_cases {
        let filename = format!("hll8_n{n}_go.sk");
        let path = serialization_test_data("go_generated_files", &filename);
        test_sketch_file(path, n, 12);
    }
}

fn assert_rust_hll_compatibility(type_name: &str, expected_type: HllType) {
    for n in [0, 1, 10, 100, 1000, 10000, 100000, 1000000] {
        let rust_filename = format!("{type_name}_n{n}_rust.sk");
        let rust_path = serialization_test_data("rust_generated_files", &rust_filename);
        let java_filename = format!("{type_name}_n{n}_java.sk");
        let java_path = serialization_test_data("java_generated_files", &java_filename);

        let rust_bytes = fs::read(&rust_path).unwrap();
        let java_bytes = fs::read(&java_path).unwrap();
        assert_ne!(rust_bytes[5] & 0x08, 0, "{rust_filename}");
        assert_eq!(rust_bytes.len(), java_bytes.len(), "{rust_filename}");
        if expected_type == HllType::Hll4 && n >= 100_000 {
            // Compact HLL4 stores 0 for lg_arr (byte 4), while Java records its internal aux
            // table lg_arr; preamble, nibbles, and compact aux coupons otherwise match bit-for-bit.
            assert_eq!(rust_bytes[..4], java_bytes[..4], "{rust_filename}");
            assert_eq!(rust_bytes[4], 0, "{rust_filename}");
            assert_eq!(rust_bytes[5..], java_bytes[5..], "{rust_filename}");
        } else {
            assert_eq!(
                rust_bytes, java_bytes,
                "Rust {rust_filename} bytes differ from {java_filename}"
            );
        }

        let sketch = HllSketch::deserialize(&rust_bytes).unwrap();
        let java_sketch = HllSketch::deserialize(&java_bytes).unwrap();
        assert_eq!(sketch.target_type(), expected_type, "{rust_filename}");
        assert_eq!(sketch.is_empty(), n == 0, "{rust_filename}");
        if n <= 1 || (expected_type != HllType::Hll4 && n >= 1000) {
            assert_eq!(sketch.serialize(), rust_bytes, "{rust_filename}");
        }
        assert_hll_sketches_eq(&sketch, &java_sketch, &rust_filename);
        test_sketch_file(rust_path, n, 12);
    }
}

#[test]
fn test_rust_hll4_compatibility() {
    assert_rust_hll_compatibility("hll4", HllType::Hll4);
}

#[test]
fn test_rust_hll6_compatibility() {
    assert_rust_hll_compatibility("hll6", HllType::Hll6);
}

#[test]
fn test_rust_hll8_compatibility() {
    assert_rust_hll_compatibility("hll8", HllType::Hll8);
}

#[test]
fn test_rust_hll_union_compatibility() {
    for (type_name, expected_type) in [
        ("hll4", HllType::Hll4),
        ("hll6", HllType::Hll6),
        ("hll8", HllType::Hll8),
    ] {
        let filename = format!("{type_name}_union_rust.sk");
        let path = serialization_test_data("rust_generated_files", &filename);
        let bytes = fs::read(&path).unwrap();
        assert_ne!(bytes[5] & 0x08, 0, "{filename}");
        let sketch = HllSketch::deserialize(&bytes).unwrap();

        assert_eq!(sketch.lg_config_k(), 12, "{filename}");
        assert_eq!(sketch.target_type(), expected_type, "{filename}");
        assert!(!sketch.is_empty(), "{filename}");
        assert_that!(
            6000.0,
            all!(
                ge(sketch.lower_bound(NumStdDev::Two)),
                le(sketch.upper_bound(NumStdDev::Two))
            ),
            "{filename}"
        );

        test_sketch_file(path, 6000, 12);
    }
}

#[test]
fn updatable_list_preserves_coupon_order_after_duplicate_updates() {
    let mut sketch = HllSketch::new(14, HllType::Hll8).unwrap();
    for value in [2, 0, 1] {
        sketch.update(value);
    }
    let compact = sketch.serialize();
    let mut updatable = compact.clone();
    updatable[5] &= !8;
    updatable.resize(8 + size_of::<[u32; 8]>(), 0);

    let mut restored = HllSketch::deserialize(&updatable).unwrap();
    for value in 0..3 {
        restored.update(value);
    }
    assert_eq!(restored.serialize(), compact);
}

#[test]
fn compact_set_preserves_stored_capacity_and_coupon_bytes() {
    let mut bytes = vec![3, 1, 7, 10, 7, 8, 0, 9, 3, 0, 0, 0];
    for coupon in [0x0400_0081_u32, 0x0400_0001, 0x0400_0101] {
        bytes.extend_from_slice(&coupon.to_le_bytes());
    }

    let restored = HllSketch::deserialize(&bytes).unwrap();

    assert_eq!(restored.serialize(), bytes);
}

#[test]
fn updatable_set_preserves_probe_positions_after_duplicate_updates() {
    let path = serialization_test_data("java_generated_files", "hll8_n10_java.sk");
    let compact = fs::read(path).unwrap();
    let mut updatable = compact[..12].to_vec();
    updatable[5] &= !8;
    let mut table = [[0; 4]; 32];
    // Occupied slots for the fixture's ten coupons, including probe collisions.
    let slots = [1, 6, 11, 16, 18, 20, 21, 26, 27, 28];
    for (slot, coupon) in slots.into_iter().zip(compact[12..].chunks_exact(4)) {
        table[slot].copy_from_slice(coupon);
    }
    updatable.extend_from_slice(table.as_flattened());

    let mut restored = HllSketch::deserialize(&updatable).unwrap();
    for value in 0..10_i64 {
        restored.update(value);
    }
    assert_eq!(restored.serialize(), compact);
}

#[test]
fn updatable_empty_list_requires_eight_empty_slots() {
    let mut bytes = HllSketch::new(12, HllType::Hll4).unwrap().serialize();
    bytes[5] &= !8; // clear the compact flag
    bytes.resize(40, 0);
    assert!(HllSketch::deserialize(&bytes).unwrap().is_empty());
    let mut occupied = bytes.clone();
    occupied[36] = 1;
    bytes.push(0);
    for invalid in [&occupied[..], &bytes[..39], &bytes] {
        assert_eq!(
            HllSketch::deserialize(invalid).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
}

#[test]
fn deserialize_frame_returns_remainder_and_rejects_invalid_data() {
    let mut first = HllSketch::new(8, HllType::Hll4).unwrap().serialize();
    first[5] &= !8; // Updatable list images store all eight coupon slots.
    first.resize(40, 0);
    let mut sketch = HllSketch::new(8, HllType::Hll6).unwrap();
    for i in 0..500 {
        sketch.update(i);
    }
    let second = sketch.serialize();
    let (decoded_first, decoded_second) = assert_deserialize_frames(
        &first,
        &second,
        HllSketch::deserialize_frame,
        HllSketch::deserialize_frame,
    );
    assert!(decoded_first.is_empty());
    assert_eq!(decoded_second.estimate(), sketch.estimate());
}
