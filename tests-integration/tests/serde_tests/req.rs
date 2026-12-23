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

use datasketches::codec::Value;
use datasketches::common::NonNanFloat;
use datasketches::common::SearchCriteria;
use datasketches::req::RankAccuracy;
use datasketches::req::ReqSketch;
use googletest::assert_that;
use googletest::prelude::anything;
use googletest::prelude::err;
use googletest::prelude::ok;

use crate::assert_deserialize_frames;
use crate::serialization_test_data;

type ReqF32 = NonNanFloat<f32>;
type ReqF64 = NonNanFloat<f64>;

fn req_f32(value: f32) -> ReqF32 {
    NonNanFloat::<f32>::new(value).unwrap()
}

fn req_f64(value: f64) -> ReqF64 {
    NonNanFloat::<f64>::new(value).unwrap()
}

// ---------- Rust ↔ Rust round-trip ----------

fn round_trip_one<T>(k: u16, ra: RankAccuracy, n: u64, make_item: impl Fn(u64) -> T)
where
    T: Clone + Ord + Value + std::fmt::Debug,
{
    let mut a: ReqSketch<T> = ReqSketch::new(k, ra).unwrap();
    for i in 0..n {
        a.update(make_item(i));
    }
    let bytes = a.serialize();
    let b: ReqSketch<T> = ReqSketch::deserialize(&bytes).unwrap();
    assert_eq!(a.total_weight(), b.total_weight());
    assert_eq!(a.k(), b.k());
    assert_eq!(a.rank_accuracy(), b.rank_accuracy());
    assert_eq!(a.min_item(), b.min_item());
    assert_eq!(a.max_item(), b.max_item());
    assert_eq!(bytes, b.serialize(), "non-stable serialization");
}

#[test]
fn round_trip_f64_matrix() {
    for &k in &[4u16, 12, 1024] {
        for &ra in &[RankAccuracy::HighRank, RankAccuracy::LowRank] {
            for &n in &[0u64, 1, 4, 5, 100, 10_000] {
                round_trip_one::<ReqF64>(k, ra, n, |i| req_f64(i as f64));
            }
        }
    }
}

#[test]
fn round_trip_f32_basic() {
    for &n in &[0u64, 1, 4, 5, 1000] {
        round_trip_one::<ReqF32>(12, RankAccuracy::HighRank, n, |i| req_f32(i as f32));
    }
}

#[test]
fn round_trip_i64_basic() {
    for &n in &[0u64, 1, 4, 5, 1000] {
        round_trip_one::<i64>(12, RankAccuracy::HighRank, n, |i| i as i64);
    }
}

// ---------- Deserialize error paths ----------
//
// Each test crafts a malformed byte sequence and asserts that deserialize returns
// Err, exercising the validation guards in ReqSketch::deserialize.

use datasketches::error::ErrorKind;

#[test]
fn deserialize_truncated_preamble() {
    // Less than 8 bytes — can't even read the fixed preamble.
    for n in 0..8usize {
        let bytes = vec![0u8; n];
        let result = ReqSketch::<ReqF32>::deserialize(&bytes);
        assert_that!(result, err(anything()), "preamble length: {n}");
    }
}

#[test]
fn deserialize_wrong_family_id() {
    // Valid preamble structure but family != 17.
    // Flags=4 (IS_EMPTY), k=12 (little-endian: 12, 0).
    let bytes = [
        2u8,  // preamble_ints (PREAMBLE_INTS_EXACT)
        1u8,  // serial_version
        99u8, // family — wrong (REQ is 17)
        4u8,  // flags (IS_EMPTY)
        12u8, 0u8, // k = 12
        0u8, // num_levels
        0u8, // num_raw_items
    ];
    let result = ReqSketch::<ReqF32>::deserialize(&bytes);
    assert_that!(result, err(anything()));
    let err = result.unwrap_err();
    assert_eq!(
        err.kind(),
        ErrorKind::InvalidData,
        "wrong error kind: {:?}",
        err.kind()
    );
}

#[test]
fn deserialize_wrong_serial_version() {
    // Serial version != 1 should be rejected.
    let bytes = [
        2u8, 99u8, // serial_version — wrong (REQ uses 1)
        17u8, 4u8, // IS_EMPTY
        12u8, 0u8, 0u8, 0u8,
    ];
    let result = ReqSketch::<ReqF32>::deserialize(&bytes);
    assert_that!(result, err(anything()));
}

#[test]
fn deserialize_invalid_preamble_ints() {
    // preamble_ints must be 2 (exact) or 4 (estimation). Try 3.
    let bytes = [3u8, 1, 17, 4, 12, 0, 0, 0];
    let result = ReqSketch::<ReqF32>::deserialize(&bytes);
    assert_that!(result, err(anything()));
}

#[test]
fn deserialize_rejects_non_empty_zero_levels() {
    // Non-empty flags with num_levels=0 used to create a sketch with n=1 but
    // no level-0 compactor, causing the next update to panic.
    let bytes = [
        2u8, // PREAMBLE_INTS_EXACT
        1, 17, 8u8, // IS_HIGH_RANK only: not empty, not raw
        12, 0,   // k
        0u8, // num_levels=0 is invalid for non-empty sketches
        0u8,
    ];
    let result = ReqSketch::<ReqF32>::deserialize(&bytes);
    assert_that!(result, err(anything()));
}

#[test]
fn deserialize_rejects_inconsistent_raw_items_header() {
    // RAW_ITEMS is only valid for one non-empty level with 1..=4 raw items.
    let raw_with_no_items = [
        2u8, 1, 17, 24u8, // IS_HIGH_RANK | RAW_ITEMS
        12, 0, 1u8, // num_levels
        0u8, // invalid raw item count
    ];
    assert_that!(
        ReqSketch::<ReqF32>::deserialize(&raw_with_no_items),
        err(anything())
    );

    let raw_with_two_levels = [
        4u8, 1, 17, 24u8, // IS_HIGH_RANK | RAW_ITEMS
        12, 0, 2u8, // invalid for raw-items sketches
        1u8,
    ];
    assert_that!(
        ReqSketch::<ReqF32>::deserialize(&raw_with_two_levels),
        err(anything())
    );
}

#[test]
fn deserialize_odd_k() {
    // k must be even. Try k=11.
    let bytes = [
        2u8, 1, 17, 4u8, // IS_EMPTY
        11u8, 0u8, // k=11 (odd)
        0u8, 0u8,
    ];
    assert_invalid_data(&bytes);
}

#[test]
fn deserialize_k_out_of_range() {
    // k must be in [4, 1024]. Try k=2 (too small).
    let bytes_small = [2u8, 1, 17, 4, 2, 0, 0, 0];
    assert_invalid_data(&bytes_small);

    // k=2048 (too large): little-endian 2048 = [0x00, 0x08]
    let bytes_big = [2u8, 1, 17, 4, 0, 8, 0, 0];
    assert_invalid_data(&bytes_big);
}

#[test]
fn deserialize_truncated_estimation_mode() {
    // preamble_ints=4, num_levels=2 (multi-level), not empty — code will try to read
    // n (u64) + min_f32 + max_f32 + compactor preambles, but we provide nothing beyond
    // the 8-byte preamble.
    // flags=8 (IS_HIGH_RANK only — not empty, not raw).
    let bytes = [
        4u8, // PREAMBLE_INTS_ESTIMATION
        1, 17, 8u8, // IS_HIGH_RANK only (not empty, not raw)
        12, 0,   // k
        2u8, // num_levels = 2 (triggers n/min/max read)
        0u8, /* num_raw_items
              * no payload — truncated */
    ];
    let result = ReqSketch::<ReqF32>::deserialize(&bytes);
    assert_that!(result, err(anything()));
}

#[test]
fn deserialize_truncated_raw_items() {
    // raw_items=true (FLAG_RAW_ITEMS=0x10), num_raw_items=3, but only 1 f32 follows.
    // flags = IS_HIGH_RANK | RAW_ITEMS = 8 | 16 = 24, num_levels=1
    let bytes = [
        2u8, 1, 17, 24u8, // IS_HIGH_RANK | RAW_ITEMS
        12, 0, 1u8, // num_levels=1
        3u8, // num_raw_items=3 (but only 1 f32 supplied)
        0u8, 0, 0x80, 0x3f, // 1.0_f32 (only 1 of the 3 promised items)
    ];
    let result = ReqSketch::<ReqF32>::deserialize(&bytes);
    assert_that!(result, err(anything()));
}

#[test]
fn merge_preserves_order_across_serde_round_trip() {
    let mut high = ReqSketch::<ReqF64>::default();
    let mut low = ReqSketch::<ReqF64>::default();

    for value in 1000..=1072 {
        high.update(req_f64(value as f64));
    }
    for value in 0..=72 {
        low.update(req_f64(value as f64));
    }

    high.merge(&low).unwrap();
    let restored = ReqSketch::<ReqF64>::deserialize(&high.serialize()).unwrap();
    let view = restored.sorted_view();

    for value in 0..=1072 {
        let value = req_f64(value as f64);
        assert_eq!(
            restored.rank(&value, SearchCriteria::Inclusive).unwrap(),
            view.rank(&value, SearchCriteria::Inclusive).unwrap(),
        );
    }
}

// ---------- Deserialize hardening: malformed compactor fields ----------
//
const EXACT_COMPACTOR_OFFSET: usize = 8;
const ESTIMATION_COMPACTOR_OFFSET: usize = 24;
const STATE_OFFSET: usize = 0;
const SECTION_SIZE_RAW_OFFSET: usize = 8;
const LG_WEIGHT_OFFSET: usize = 12;
const NUM_SECTIONS_OFFSET: usize = 13;
const NUM_ITEMS_OFFSET: usize = 16;
const FLAG_LEVEL_ZERO_SORTED: u8 = 1 << 5;

fn exact_image(k: u16, items: &[f32]) -> Vec<u8> {
    let mut bytes = vec![2u8, 1, 17, 8];
    bytes.extend_from_slice(&k.to_le_bytes());
    bytes.extend_from_slice(&[1, 0]);
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&(k as f32).to_le_bytes());
    bytes.extend_from_slice(&[0, 3, 0, 0]);
    bytes.extend_from_slice(&(items.len() as u32).to_le_bytes());
    for item in items {
        bytes.extend_from_slice(&item.to_le_bytes());
    }
    bytes
}

fn estimation_image(k: u16, n: u64) -> Vec<u8> {
    let mut sketch = ReqSketch::<ReqF32>::new(k, RankAccuracy::HighRank).unwrap();
    for item in 1..=n {
        sketch.update(req_f32(item as f32));
    }
    let bytes = sketch.serialize();
    assert!(bytes[6] > 1);
    bytes
}

fn read_u64(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
}

fn assert_invalid_data(bytes: &[u8]) {
    let error = ReqSketch::<ReqF32>::deserialize(bytes).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

#[test]
fn canonical_exact_image_is_valid() {
    let bytes = exact_image(12, &[1.0, 2.0, 3.0, 4.0, 5.0]);
    assert_that!(ReqSketch::<ReqF32>::deserialize(&bytes), ok(anything()));
}

#[test]
fn deserialize_rejects_trailing_bytes() {
    let mut singleton = ReqSketch::<ReqF32>::default();
    singleton.update(req_f32(1.0));
    for mut bytes in [
        ReqSketch::<ReqF32>::default().serialize(),
        singleton.serialize(),
        exact_image(12, &[1.0, 2.0, 3.0, 4.0, 5.0]),
        estimation_image(12, 1_000),
    ] {
        bytes.push(0);
        assert_invalid_data(&bytes);
    }
}

#[test]
fn deserialize_rejects_issue_218_states() {
    let mut zero_sections = exact_image(12, &[1.0, 2.0, 3.0, 4.0, 5.0]);
    zero_sections[EXACT_COMPACTOR_OFFSET + NUM_SECTIONS_OFFSET] = 0;
    assert_invalid_data(&zero_sections);

    let mut wrong_weight = exact_image(12, &[1.0, 2.0, 3.0, 4.0, 5.0]);
    wrong_weight[EXACT_COMPACTOR_OFFSET + LG_WEIGHT_OFFSET] = 63;
    assert_invalid_data(&wrong_weight);
}

#[test]
fn deserialize_rejects_inconsistent_weighted_count() {
    let mut bytes = estimation_image(12, 1_000);
    bytes[8..16].copy_from_slice(&1_001u64.to_le_bytes());
    assert_invalid_data(&bytes);
}

#[test]
fn deserialize_rejects_unreachable_section_configuration() {
    for raw in [
        0.0f32,
        -6.0,
        f32::NAN,
        f32::INFINITY,
        f32::NEG_INFINITY,
        f32::MAX,
    ] {
        let mut invalid_raw = exact_image(12, &[1.0, 2.0, 3.0, 4.0, 5.0]);
        invalid_raw[EXACT_COMPACTOR_OFFSET + SECTION_SIZE_RAW_OFFSET
            ..EXACT_COMPACTOR_OFFSET + SECTION_SIZE_RAW_OFFSET + 4]
            .copy_from_slice(&raw.to_le_bytes());
        assert_invalid_data(&invalid_raw);
    }

    // (4_294_967_808.0 / 2.0) = 0x8000_0100; shifting left in u32 would wrap to 512 == k.
    let mut wrapping_raw = exact_image(512, &[1.0, 2.0, 3.0, 4.0, 5.0]);
    wrapping_raw[EXACT_COMPACTOR_OFFSET + SECTION_SIZE_RAW_OFFSET
        ..EXACT_COMPACTOR_OFFSET + SECTION_SIZE_RAW_OFFSET + 4]
        .copy_from_slice(&4_294_967_808.0f32.to_le_bytes());
    assert_invalid_data(&wrapping_raw);

    let mut invalid_sections = exact_image(12, &[1.0, 2.0, 3.0, 4.0, 5.0]);
    invalid_sections[EXACT_COMPACTOR_OFFSET + NUM_SECTIONS_OFFSET] = 6;
    assert_invalid_data(&invalid_sections);
}

#[test]
fn deserialize_accepts_java_minimum_section_schedule() {
    let mut bytes = estimation_image(6, 1_250);
    let compactor = ESTIMATION_COMPACTOR_OFFSET;
    assert_eq!(read_u64(&bytes, compactor + STATE_OFFSET), 32);

    let java_raw = (6.0 / std::f64::consts::SQRT_2) as f32;
    bytes[compactor + SECTION_SIZE_RAW_OFFSET..compactor + SECTION_SIZE_RAW_OFFSET + 4]
        .copy_from_slice(&java_raw.to_le_bytes());
    bytes[compactor + NUM_SECTIONS_OFFSET] = 6;

    let mut sketch = ReqSketch::<ReqF32>::deserialize(&bytes).unwrap();
    for item in 1_251..=2_500 {
        sketch.update(req_f32(item as f32));
    }
    let continued = sketch.serialize();
    assert_that!(ReqSketch::<ReqF32>::deserialize(&continued), ok(anything()));
}

#[test]
fn deserialize_accepts_safe_section_size_drift() {
    let mut bytes = estimation_image(10, 2_562);
    let raw_offset = ESTIMATION_COMPACTOR_OFFSET + SECTION_SIZE_RAW_OFFSET;
    let raw_bits = u32::from_le_bytes(bytes[raw_offset..raw_offset + 4].try_into().unwrap());
    assert_eq!(read_u64(&bytes, ESTIMATION_COMPACTOR_OFFSET), 32);
    assert_eq!(f32::from_bits(raw_bits), 5.0);
    assert_eq!(bytes[ESTIMATION_COMPACTOR_OFFSET + NUM_SECTIONS_OFFSET], 12);

    // One ULP below 5.0 rounds to a section size of 4 rather than 6.
    bytes[raw_offset..raw_offset + 4].copy_from_slice(&(raw_bits - 1).to_le_bytes());
    let mut sketch = ReqSketch::<ReqF32>::deserialize(&bytes).unwrap();
    sketch.update(req_f32(2_563.0));
    assert_that!(
        ReqSketch::<ReqF32>::deserialize(&sketch.serialize()),
        ok(anything())
    );
}

#[test]
fn deserialize_accepts_opaque_compactor_state() {
    let mut bytes = estimation_image(12, 1_000);
    let compactor = ESTIMATION_COMPACTOR_OFFSET;
    let state = 501u64;
    bytes[compactor + STATE_OFFSET..compactor + STATE_OFFSET + 8]
        .copy_from_slice(&state.to_le_bytes());
    let mut raw = 12.0f32;
    for _ in 0..2 {
        raw /= std::f32::consts::SQRT_2;
    }
    bytes[compactor + SECTION_SIZE_RAW_OFFSET..compactor + SECTION_SIZE_RAW_OFFSET + 4]
        .copy_from_slice(&raw.to_le_bytes());
    bytes[compactor + NUM_SECTIONS_OFFSET] = 12;
    let mut sketch = ReqSketch::<ReqF32>::deserialize(&bytes).unwrap();
    sketch.update(req_f32(1_001.0));
    assert_that!(
        ReqSketch::<ReqF32>::deserialize(&sketch.serialize()),
        ok(anything())
    );
}

#[test]
fn complementary_compactor_states_do_not_overflow_on_merge() {
    let items: Vec<f32> = (0..192).map(|item| item as f32).collect();
    let mut raw = 12.0f32;
    for _ in 0..4 {
        raw /= std::f32::consts::SQRT_2;
    }

    let states = [0xAAAA_AAAA_AAAA_AAAAu64, 0x5555_5555_5555_5555u64];
    assert_eq!(states[0] | states[1], u64::MAX);
    let mut sketches = states.map(|state| {
        let mut bytes = exact_image(12, &items);
        let compactor = EXACT_COMPACTOR_OFFSET;
        bytes[compactor + STATE_OFFSET..compactor + STATE_OFFSET + 8]
            .copy_from_slice(&state.to_le_bytes());
        bytes[compactor + SECTION_SIZE_RAW_OFFSET..compactor + SECTION_SIZE_RAW_OFFSET + 4]
            .copy_from_slice(&raw.to_le_bytes());
        bytes[compactor + NUM_SECTIONS_OFFSET] = 48;
        ReqSketch::<ReqF32>::deserialize(&bytes).unwrap()
    });
    let (left, right) = sketches.split_at_mut(1);
    left[0].merge(&right[0]).unwrap();
}

#[test]
fn deserialize_normalizes_false_sorted_claim_and_rejects_nan() {
    let mut unsorted = exact_image(12, &[3.0, 4.0, 5.0, 1.0, 2.0]);
    unsorted[3] |= FLAG_LEVEL_ZERO_SORTED;
    let sketch = ReqSketch::<ReqF32>::deserialize(&unsorted).unwrap();
    assert_eq!(
        sketch
            .rank(&req_f32(2.0), SearchCriteria::Inclusive)
            .unwrap(),
        sketch
            .sorted_view()
            .rank(&req_f32(2.0), SearchCriteria::Inclusive)
            .unwrap(),
    );

    let nan = exact_image(12, &[1.0, 2.0, f32::NAN, 4.0, 5.0]);
    assert_invalid_data(&nan);
}

#[test]
fn deserialize_rejects_invalid_extrema_and_raw_nan() {
    let mut nan_min = estimation_image(12, 1_000);
    nan_min[16..20].copy_from_slice(&f32::NAN.to_le_bytes());
    assert_invalid_data(&nan_min);

    let mut reversed = estimation_image(12, 1_000);
    reversed[16..20].copy_from_slice(&2.0f32.to_le_bytes());
    reversed[20..24].copy_from_slice(&1.0f32.to_le_bytes());
    assert_invalid_data(&reversed);

    let mut extrema_exclude_retained_items = estimation_image(12, 1_000);
    extrema_exclude_retained_items[16..20].copy_from_slice(&500.0f32.to_le_bytes());
    extrema_exclude_retained_items[20..24].copy_from_slice(&500.0f32.to_le_bytes());
    assert_invalid_data(&extrema_exclude_retained_items);

    let mut raw_nan = vec![2u8, 1, 17, 8 | 16, 12, 0, 1, 1];
    raw_nan.extend_from_slice(&f32::NAN.to_le_bytes());
    assert_invalid_data(&raw_nan);
}

#[test]
fn deserialize_rejects_noncanonical_exact_mode() {
    assert_invalid_data(&exact_image(12, &[1.0]));
}

#[test]
fn deserialize_checks_sketch_capacity_across_levels() {
    let exact = exact_image(12, &[1.0; 71]);
    assert_eq!(
        ReqSketch::<ReqF32>::deserialize(&exact)
            .unwrap()
            .num_retained(),
        71
    );
    assert_invalid_data(&exact_image(12, &[1.0; 72]));

    let two_levels = |lower: usize, upper: usize| {
        let mut bytes = vec![4, 1, 17, 8, 12, 0, 2, 0];
        bytes.extend_from_slice(&((lower + 2 * upper) as u64).to_le_bytes());
        bytes.extend_from_slice(&1.0f32.to_le_bytes());
        bytes.extend_from_slice(&1.0f32.to_le_bytes());
        for (level, count) in [(0, lower), (1, upper)] {
            let mut image = exact_image(12, &vec![1.0; count]);
            image[EXACT_COMPACTOR_OFFSET + LG_WEIGHT_OFFSET] = level;
            bytes.extend_from_slice(&image[EXACT_COMPACTOR_OFFSET..]);
        }
        bytes
    };
    let sketch = ReqSketch::<ReqF32>::deserialize(&two_levels(88, 6)).unwrap();
    assert_eq!(sketch.num_retained(), 94);
    assert_invalid_data(&two_levels(140, 4));
}

#[test]
fn deserialize_bounds_counts_before_reading_zero_byte_items() {
    use std::cell::Cell;

    use datasketches::codec::BytesReader;
    use datasketches::codec::BytesWriter;
    use datasketches::error::Error;

    #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
    struct ZeroByteItem;

    thread_local! {
        static DECODES_LEFT: Cell<usize> = const { Cell::new(5) };
    }

    impl Value for ZeroByteItem {
        fn encode(&self, _: &mut BytesWriter) {}

        fn decode(_: &mut BytesReader<'_>) -> Result<Self, Error> {
            let left = DECODES_LEFT.get();
            assert!(left > 0, "unexpected item decode");
            DECODES_LEFT.set(left - 1);
            Ok(Self)
        }
    }

    let mut sketch = ReqSketch::new(12, RankAccuracy::HighRank).unwrap();
    for _ in 0..5 {
        sketch.update(ZeroByteItem);
    }
    let mut exact = sketch.serialize();
    assert_eq!(exact.len(), 28);
    let restored = ReqSketch::<ZeroByteItem>::deserialize(&exact).unwrap();
    assert_eq!(restored.total_weight(), 5);
    assert_eq!(restored.serialize(), exact);

    let offset = EXACT_COMPACTOR_OFFSET + NUM_ITEMS_OFFSET;
    for count in [u32::MAX, 72] {
        exact[offset..].copy_from_slice(&count.to_le_bytes());
        let error = ReqSketch::<ZeroByteItem>::deserialize(&exact).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }

    for _ in 5..100 {
        sketch.update(ZeroByteItem);
    }
    let mut bytes = sketch.serialize();
    assert_eq!(bytes[6], 2);
    let offset = 16 + NUM_ITEMS_OFFSET;
    for (n, count) in [(u64::MAX, u32::MAX), (100, 101)] {
        bytes[8..16].copy_from_slice(&n.to_le_bytes());
        bytes[offset..offset + 4].copy_from_slice(&count.to_le_bytes());
        // Only the two extrema precede the invalid level-zero count.
        DECODES_LEFT.set(2);
        let error = ReqSketch::<ZeroByteItem>::deserialize(&bytes).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }
}

#[test]
fn deserialize_rejects_oversized_compactor_num_items() {
    let mut bytes = exact_image(12, &[1.0, 2.0, 3.0, 4.0, 5.0]);
    let offset = EXACT_COMPACTOR_OFFSET + NUM_ITEMS_OFFSET;
    bytes[offset..offset + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    assert_invalid_data(&bytes);
}

// ---------- Cross-language compatibility ----------
//
// Requires fixtures downloaded by `cargo x prepare-testdata`.
// If `tests/serde_tests/{cpp,java}_generated_files/` is missing, the
// `serialization_test_data` helper panics with regeneration instructions.

fn validate_cross_language_fixture(path: PathBuf, expected_n: u64) {
    let bytes =
        fs::read(&path).unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
    let sketch = ReqSketch::<ReqF32>::deserialize(&bytes)
        .unwrap_or_else(|e| panic!("deserialize failed for {}: {e}", path.display()));

    assert_eq!(
        sketch.total_weight(),
        expected_n,
        "n mismatch on {}",
        path.display()
    );
    assert_eq!(sketch.k(), 12, "k mismatch on {}", path.display());
    assert_eq!(sketch.rank_accuracy(), RankAccuracy::HighRank);

    if expected_n > 0 {
        assert_eq!(
            sketch.min_item().copied().map(NonNanFloat::into_inner),
            Some(1.0)
        );
        assert_eq!(
            sketch.max_item().copied().map(NonNanFloat::into_inner),
            Some(expected_n as f32)
        );
        sketch
            .quantile(0.5, SearchCriteria::Inclusive)
            .unwrap()
            .expect("non-empty snapshot should have a median");
    }

    let serialized = sketch.serialize();
    assert_eq!(
        bytes,
        serialized,
        "byte mismatch on {} — wire format diverges from C++/Java",
        path.display()
    );
}

fn validate_negative_fixture(dir: &str, filename: &str, m: u64) {
    let path = serialization_test_data(dir, filename);
    let bytes = fs::read(&path).unwrap();
    let sketch = ReqSketch::<ReqF32>::deserialize(&bytes).unwrap();
    let min = req_f32(-(m as f32));
    let max = req_f32(-1.0);
    assert_eq!(sketch.k(), 12, "{filename}");
    assert_eq!(sketch.rank_accuracy(), RankAccuracy::HighRank, "{filename}");
    assert!(!sketch.is_empty(), "{filename}");
    assert!(!sketch.is_estimation_mode(), "{filename}");
    assert_eq!(sketch.total_weight(), m, "{filename}");
    assert_eq!(sketch.min_item(), Some(&min), "{filename}");
    assert_eq!(sketch.max_item(), Some(&max), "{filename}");
    assert_eq!(
        sketch.quantile(0.0, SearchCriteria::Inclusive).unwrap(),
        Some(min),
        "{filename}"
    );
    assert_eq!(
        sketch.quantile(1.0, SearchCriteria::Inclusive).unwrap(),
        Some(max),
        "{filename}"
    );
    assert_eq!(
        sketch.rank(&min, SearchCriteria::Exclusive),
        Some(0.0),
        "{filename}"
    );
    assert_eq!(
        sketch.rank(&min, SearchCriteria::Inclusive),
        Some(1.0 / m as f64),
        "{filename}"
    );
    assert_eq!(
        sketch.rank(&max, SearchCriteria::Inclusive),
        Some(1.0),
        "{filename}"
    );
    assert_eq!(sketch.serialize(), bytes, "{filename}");
}

fn validate_mixed_fixture(dir: &str, filename: &str, m: u64) {
    let path = serialization_test_data(dir, filename);
    let bytes = fs::read(&path).unwrap();
    let sketch = ReqSketch::<ReqF32>::deserialize(&bytes).unwrap();
    let expected_n = 2 * m + 1;
    let min = req_f32(-(m as f32));
    let zero = req_f32(0.0);
    let max = req_f32(m as f32);
    assert_eq!(sketch.k(), 12, "{filename}");
    assert_eq!(sketch.rank_accuracy(), RankAccuracy::HighRank, "{filename}");
    assert!(!sketch.is_empty(), "{filename}");
    assert!(!sketch.is_estimation_mode(), "{filename}");
    assert_eq!(sketch.total_weight(), expected_n, "{filename}");
    assert_eq!(sketch.min_item(), Some(&min), "{filename}");
    assert_eq!(sketch.max_item(), Some(&max), "{filename}");
    assert_eq!(
        sketch.quantile(0.0, SearchCriteria::Inclusive).unwrap(),
        Some(min),
        "{filename}"
    );
    assert_eq!(
        sketch.quantile(0.5, SearchCriteria::Inclusive).unwrap(),
        Some(zero),
        "{filename}"
    );
    assert_eq!(
        sketch.quantile(1.0, SearchCriteria::Inclusive).unwrap(),
        Some(max),
        "{filename}"
    );
    assert_eq!(
        sketch.rank(&zero, SearchCriteria::Exclusive),
        Some(m as f64 / expected_n as f64),
        "{filename}"
    );
    assert_eq!(
        sketch.rank(&zero, SearchCriteria::Inclusive),
        Some((m + 1) as f64 / expected_n as f64),
        "{filename}"
    );
    assert_eq!(
        sketch.rank(&max, SearchCriteria::Inclusive),
        Some(1.0),
        "{filename}"
    );
    assert_eq!(sketch.serialize(), bytes, "{filename}");
}

#[test]
fn cpp_compatibility() {
    for n in [0u64, 1, 10, 100, 1000, 10000, 100000, 1000000] {
        let path =
            serialization_test_data("cpp_generated_files", &format!("req_float_n{n}_cpp.sk"));
        validate_cross_language_fixture(path, n);
    }
    for m in [1u64, 10] {
        validate_negative_fixture(
            "cpp_generated_files",
            &format!("req_float_negative_n{m}_cpp.sk"),
            m,
        );
        validate_mixed_fixture(
            "cpp_generated_files",
            &format!("req_float_mixed_n{m}_cpp.sk"),
            m,
        );
    }
}

#[test]
fn java_compatibility() {
    for n in [0u64, 1, 10, 100, 1000, 10000, 100000, 1000000] {
        let path =
            serialization_test_data("java_generated_files", &format!("req_float_n{n}_java.sk"));
        validate_cross_language_fixture(path, n);
    }
    for m in [1u64, 10] {
        validate_negative_fixture(
            "java_generated_files",
            &format!("req_float_negative_n{m}_java.sk"),
            m,
        );
        validate_mixed_fixture(
            "java_generated_files",
            &format!("req_float_mixed_n{m}_java.sk"),
            m,
        );
    }
}

#[test]
fn go_compatibility() {
    for n in [0u64, 1, 10, 100, 1000, 10000, 100000, 1000000] {
        let path = serialization_test_data("go_generated_files", &format!("req_float_n{n}_go.sk"));
        validate_cross_language_fixture(path, n);
    }
    for m in [1u64, 10] {
        validate_negative_fixture(
            "go_generated_files",
            &format!("req_float_negative_n{m}_go.sk"),
            m,
        );
        validate_mixed_fixture(
            "go_generated_files",
            &format!("req_float_mixed_n{m}_go.sk"),
            m,
        );
    }
}

#[test]
fn rust_compatibility() {
    for n in [0u64, 1, 10, 100, 1000, 10000, 100000, 1000000] {
        let path =
            serialization_test_data("rust_generated_files", &format!("req_float_n{n}_rust.sk"));
        validate_cross_language_fixture(path, n);
    }
    for m in [1u64, 10] {
        validate_negative_fixture(
            "rust_generated_files",
            &format!("req_float_negative_n{m}_rust.sk"),
            m,
        );
        validate_mixed_fixture(
            "rust_generated_files",
            &format!("req_float_mixed_n{m}_rust.sk"),
            m,
        );
    }
}

#[test]
fn deserialize_frame_returns_remainder_and_rejects_invalid_data() {
    let mut sketch = ReqSketch::<i64>::default();
    let empty = sketch.serialize();
    sketch.update(42);
    let populated = sketch.serialize();
    let (decoded_first, decoded_second) = assert_deserialize_frames(
        &empty,
        &populated,
        ReqSketch::<i64>::deserialize_frame,
        ReqSketch::<i64>::deserialize_frame,
    );
    assert!(decoded_first.is_empty());
    assert_eq!(decoded_second.total_weight(), 1);
}
