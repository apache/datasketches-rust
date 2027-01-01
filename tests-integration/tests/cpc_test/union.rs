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
use datasketches::cpc::CpcUnion;
use datasketches::error::ErrorKind;
use googletest::assert_that;
use googletest::prelude::near;

const RELATIVE_ERROR_FOR_LG_K_11: f64 = 0.02;

#[test]
fn test_empty() {
    let union = CpcUnion::new(11).unwrap();
    let sketch = union.to_sketch();
    assert!(sketch.is_empty());
    assert_eq!(sketch.estimate(), 0.0);
}

#[test]
fn union_queries_match_exported_sketch() {
    let mut smaller = CpcSketch::new(8).unwrap();
    smaller.update(-1);

    // Exercise empty, sparse, hybrid, pinned, and sliding inputs before and after downsampling.
    for items in [0, 8, 256, 2_048, 32_768] {
        let mut sketch = CpcSketch::new(10).unwrap();
        for value in 0..items {
            sketch.update(value);
        }
        let mut union = CpcUnion::new(10).unwrap();
        for source in [&sketch, &smaller] {
            union.update(source).unwrap();
            let result = union.to_sketch();
            assert_eq!(union.is_empty(), result.is_empty());
            assert_eq!(union.estimate(), result.estimate());
            for dev in [NumStdDev::One, NumStdDev::Two, NumStdDev::Three] {
                assert_eq!(union.lower_bound(dev), result.lower_bound(dev));
                assert_eq!(union.upper_bound(dev), result.upper_bound(dev));
            }
        }
    }
}

#[test]
fn test_two_values() {
    let mut sketch = CpcSketch::new(11).unwrap();
    sketch.update(1);
    let mut union = CpcUnion::new(11).unwrap();
    union.update(&sketch).unwrap();

    let result = union.to_sketch();
    assert!(!result.is_empty());
    assert_eq!(result.estimate(), 1.0);

    sketch.update(2);
    union.update(&sketch).unwrap();
    let result = union.to_sketch();
    assert!(!result.is_empty());
    assert_that!(
        result.estimate(),
        near(2.0, RELATIVE_ERROR_FOR_LG_K_11 * 2.0)
    );
}

#[test]
fn test_custom_seed() {
    let mut sketch = CpcSketch::with_seed(11, 123).unwrap();
    sketch.update(1);
    sketch.update(2);
    sketch.update(3);

    let mut union = CpcUnion::with_seed(11, 123).unwrap();
    union.update(&sketch).unwrap();
    let mut from_bytes = CpcUnion::with_seed(11, 123).unwrap();
    from_bytes.update_serialized(&sketch.serialize()).unwrap();
    assert_eq!(from_bytes.serialize(), union.serialize());
    let result = union.to_sketch();
    assert!(!result.is_empty());
    assert_that!(
        result.estimate(),
        near(3.0, RELATIVE_ERROR_FOR_LG_K_11 * 3.0)
    );
}

#[test]
fn update_serialized_matches_deserialize_and_update() {
    // Empty, Sparse, Hybrid, Pinned without and with a table, and Sliding.
    let images = [0, 16, 64, 256, 1_500, 8_192].map(|items| {
        let mut sketch = CpcSketch::new(8).unwrap();
        for value in 0..items {
            sketch.update(value);
        }
        sketch.serialize()
    });

    for lg_k in [6, 8, 10] {
        // Start each merge with an empty union, a sparse accumulator, or a matrix.
        for initial in [0, 3, 256] {
            let mut prefix = CpcSketch::new(lg_k).unwrap();
            for value in -initial..0 {
                prefix.update(value);
            }
            let mut base = CpcUnion::new(lg_k).unwrap();
            base.update_serialized(&prefix.serialize()).unwrap();
            for bytes in &images {
                let mut expected = CpcUnion::new(lg_k).unwrap();
                expected.update(&prefix).unwrap();
                expected
                    .update(&CpcSketch::deserialize(bytes).unwrap())
                    .unwrap();

                let mut actual = base.clone();
                actual.update_serialized(bytes).unwrap();
                assert_eq!(actual.lg_k(), expected.lg_k());
                assert_eq!(actual.serialize(), expected.serialize());
            }
        }
    }
}

#[test]
fn update_serialized_downsamples_sparse_input_past_sparse_mode() {
    let mut source = CpcSketch::new(14).unwrap();
    for value in 0..1_000 {
        source.update(value);
    }
    let bytes = source.serialize();
    for initial in [0, 3] {
        let mut prefix = CpcSketch::new(8).unwrap();
        for value in -initial..0 {
            prefix.update(value);
        }
        let mut expected = CpcUnion::new(8).unwrap();
        expected.update(&prefix).unwrap();
        let mut actual = expected.clone();
        expected
            .update(&CpcSketch::deserialize(&bytes).unwrap())
            .unwrap();
        actual.update_serialized(&bytes).unwrap();
        assert_eq!(actual.serialize(), expected.serialize());
    }
}

#[test]
fn update_serialized_rejects_decoded_sentinel() {
    let mut prefix = CpcSketch::new(8).unwrap();
    prefix.update(1);
    let mut union = CpcUnion::new(8).unwrap();
    union.update(&prefix).unwrap();
    let before = union.serialize();

    let window_words = 1u32 << 21;
    let mut bytes = vec![0u8; 24 + 4 * window_words as usize + 8];
    bytes[..8].copy_from_slice(&CpcSketch::new(26).unwrap().serialize()[..8]);
    bytes[0] = 6;
    bytes[5] = (1 << 1) | (1 << 3) | (1 << 4); // Compressed, table, window, no HIP.
    bytes[12..16].copy_from_slice(&1u32.to_le_bytes());
    bytes[16..20].copy_from_slice(&2u32.to_le_bytes());
    bytes[20..24].copy_from_slice(&window_words.to_le_bytes());

    // Column 63 encodes as 55 for Pinned and 14 for Sliding at offset 1, phase 0.
    // The 12-bit column code is followed by a unary stop bit and 26 one bits for the last row.
    for (coupons, code) in [(1u32 << 25, 0x6ffu64), (4 << 26, 0xb3f)] {
        bytes[8..12].copy_from_slice(&coupons.to_le_bytes());
        let pair = code | (((1u64 << 27) - 1) << 12);
        bytes
            .last_chunk_mut::<8>()
            .unwrap()
            .copy_from_slice(&pair.to_le_bytes());
        assert_eq!(
            union.update_serialized(&bytes).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(union.serialize(), before);
    }
}

#[test]
fn update_serialized_errors_leave_union_unchanged() {
    let mut sparse = CpcSketch::new(8).unwrap();
    for value in 0..16 {
        sparse.update(value);
    }
    let mut pinned = CpcSketch::new(5).unwrap();
    for value in 0..32 {
        pinned.update(value);
    }

    // Shorten both the declared and actual lengths so the frame fits but the decoder runs
    // out of bits partway through the table-only or window-only stream.
    let mut pairs = sparse.serialize();
    let mut window = pinned.serialize();
    for bytes in [&mut pairs, &mut window] {
        bytes[12..16].copy_from_slice(&1u32.to_le_bytes());
        bytes.truncate(4 * usize::from(bytes[0]) + 4);
    }
    let mut invalid_column = sparse.serialize();
    invalid_column[4] = 1;
    let mut trailing = pinned.serialize();
    trailing.push(0);
    let mut empty = CpcSketch::new(8).unwrap().serialize();
    empty.push(0);
    let mut other_seed = CpcSketch::with_seed(8, 123).unwrap();
    let other_empty = other_seed.serialize();
    other_seed.update(1);
    let other_nonempty = other_seed.serialize();

    for initial in [0, 3, 256] {
        let mut sketch = CpcSketch::new(10).unwrap();
        for value in 0..initial {
            sketch.update(value);
        }
        let mut union = CpcUnion::new(10).unwrap();
        union.update(&sketch).unwrap();
        let before = union.serialize();
        for (bytes, kind) in [
            (&empty[..7], ErrorKind::InvalidData),
            (&empty[..], ErrorKind::InvalidData),
            (&pairs[..pairs.len() - 1], ErrorKind::InvalidData),
            (&pairs[..], ErrorKind::InvalidData),
            (&invalid_column[..], ErrorKind::InvalidData),
            (&window[..], ErrorKind::InvalidData),
            (&trailing[..], ErrorKind::InvalidData),
            (&other_empty[..], ErrorKind::InvalidArgument),
            (&other_nonempty[..], ErrorKind::InvalidArgument),
        ] {
            assert_eq!(union.update_serialized(bytes).unwrap_err().kind(), kind);
            assert_eq!(union.lg_k(), 10);
            assert_eq!(union.serialize(), before);
        }
    }
}

#[test]
fn test_custom_seed_mismatch() {
    let mut sketch = CpcSketch::with_seed(11, 123).unwrap();
    sketch.update(1);
    sketch.update(2);
    sketch.update(3);

    let mut union = CpcUnion::with_seed(11, 234).unwrap();
    let error = union.update(&sketch).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
}

#[test]
fn test_sliding_union_matches_single_sketch() {
    let mut key = 0;
    let mut sketch = CpcSketch::new(11).unwrap();
    let mut union = CpcUnion::new(11).unwrap();
    for _ in 0..32 {
        let mut tmp = CpcSketch::new(11).unwrap();
        for _ in 0..8192 {
            sketch.update(key);
            tmp.update(key);
            key += 1;
        }
        union.update(&tmp).unwrap();
    }
    let result = union.to_sketch();
    assert!(!result.is_empty());
    let estimate = sketch.estimate();
    assert_that!(
        result.estimate(),
        near(estimate, RELATIVE_ERROR_FOR_LG_K_11 * estimate)
    );
}

#[test]
fn union_folds_wider_coupon_rows_to_the_destination_precision() {
    // Exercise a Hybrid, Pinned, and Sliding source with four rows per destination row.
    for items in [256, 2_048, 32_768] {
        let mut wide = CpcSketch::new(10).unwrap();
        let mut narrow = CpcSketch::new(8).unwrap();
        for value in 0..items {
            wide.update(value);
            narrow.update(value);
        }

        let mut folded = CpcUnion::new(8).unwrap();
        folded.update(&wide).unwrap();
        let mut direct = CpcUnion::new(8).unwrap();
        direct.update(&narrow).unwrap();
        assert_eq!(folded.serialize(), direct.serialize());
    }
}

#[test]
fn test_reduce_k() {
    for (initial_lg_12, lg_11_count, expected_est) in [
        (0_u64, 10_000_u64, 10_000.0),
        (100, 1_000, 1_000.0),
        (500, 1_000, 1_000.0),
    ] {
        let mut union = CpcUnion::new(12).unwrap();
        if initial_lg_12 > 0 {
            let mut sketch12 = CpcSketch::new(12).unwrap();
            for i in 0..initial_lg_12 {
                sketch12.update(i);
            }
            union.update(&sketch12).unwrap();
        }
        let mut sketch11 = CpcSketch::new(11).unwrap();
        for i in 0..lg_11_count {
            sketch11.update(i);
        }
        union.update(&sketch11).unwrap();

        let result = union.to_sketch();
        assert_eq!(result.lg_k(), 11);
        assert_that!(
            result.estimate(),
            near(expected_est, RELATIVE_ERROR_FOR_LG_K_11 * expected_est)
        );
    }
}
