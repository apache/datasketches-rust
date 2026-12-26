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

use std::fmt::Debug;
use std::fs;

use datasketches::codec::BytesReader;
use datasketches::codec::BytesWriter;
use datasketches::codec::Value;
use datasketches::common::NonNanFloat;
use datasketches::error::Error;
use datasketches::error::ErrorKind;
use datasketches::kll::KllSketch;
use tests_integration::KLL_DEFAULT_K as DEFAULT_K;
use tests_integration::NumericString;

use crate::assert_deserialize_frames;
use crate::serialization_test_data;

const SIZES: [u64; 8] = [0, 1, 10, 100, 1_000, 10_000, 100_000, 1_000_000];

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Record {
    key: i64,
    category: u16,
}

impl Value for Record {
    fn encode(&self, writer: &mut BytesWriter) {
        self.key.encode(writer);
        writer.write_u16_le(self.category);
    }

    fn decode(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        Ok(Self {
            key: i64::decode(reader)?,
            category: reader.read_u16_le()?,
        })
    }
}

fn check_snapshot<T: Clone + Ord + Value + Debug>(
    language: &str,
    item_type: &str,
    n: u64,
    item: impl Fn(u64) -> T,
) {
    let filename = format!("kll_{item_type}_n{n}_{language}.sk");
    let path = serialization_test_data(&format!("{language}_generated_files"), &filename);
    let bytes = fs::read(path).unwrap();
    let sketch =
        KllSketch::<T>::deserialize(&bytes).unwrap_or_else(|error| panic!("{filename}: {error}"));

    assert_eq!(sketch.k(), DEFAULT_K, "{filename}");
    assert_eq!(sketch.total_weight(), n, "{filename}");
    assert_eq!(
        sketch.is_estimation_mode(),
        n > u64::from(DEFAULT_K),
        "{filename}"
    );
    assert_eq!(sketch.is_empty(), n == 0, "{filename}");
    assert_eq!(
        sketch.min_item(),
        (n > 0).then(|| item(1)).as_ref(),
        "{filename}"
    );
    assert_eq!(
        sketch.max_item(),
        (n > 0).then(|| item(n)).as_ref(),
        "{filename}"
    );
    assert_eq!(sketch.serialize(), bytes, "{filename}");
}

fn check_snapshots<T: Clone + Ord + Value + Debug>(item_type: &str, item: impl Fn(u64) -> T) {
    for language in ["cpp", "go", "java", "rust"] {
        for n in SIZES {
            check_snapshot(language, item_type, n, &item);
        }
    }
}

#[test]
fn reads_float_snapshots() {
    check_snapshots("float", |i| NonNanFloat::<f32>::new(i as f32).unwrap());
}

#[test]
fn reads_double_snapshots() {
    check_snapshots("double", |i| NonNanFloat::<f64>::new(i as f64).unwrap());
}

#[test]
fn reads_long_snapshots() {
    check_snapshots("long", |i| i as i64);
}

#[test]
fn reads_numeric_string_snapshots() {
    check_snapshots("string", |i| NumericString(i.to_string()));
}

#[test]
fn reads_rust_string_snapshots_in_lexicographic_order() {
    for n in SIZES {
        let width = n.to_string().len();
        check_snapshot("rust", "string", n, |i| format!("{i:>width$}"));
    }
}

#[test]
fn test_custom_kll_value_roundtrip() {
    let mut sketch = KllSketch::<Record>::new(64).unwrap();
    for key in 0..1_000 {
        sketch.update(Record {
            key,
            category: (key % 7) as u16,
        });
    }

    let decoded = KllSketch::<Record>::deserialize(&sketch.serialize()).unwrap();

    assert_eq!(decoded.serialize(), sketch.serialize());
    assert_eq!(decoded.k(), sketch.k());
    assert_eq!(decoded.total_weight(), 1_000);
    assert_eq!(decoded.num_retained(), sketch.num_retained());
    assert_eq!(decoded.min_item(), sketch.min_item());
    assert_eq!(decoded.max_item(), sketch.max_item());
}

#[test]
fn test_rejects_truncated_or_trailing_data() {
    let mut sketch = KllSketch::<NonNanFloat<f32>>::default();
    for value in 0..1_000 {
        sketch.update(NonNanFloat::<f32>::new(value as f32).unwrap());
    }
    let bytes = sketch.serialize();

    for length in [7, 15, bytes.len() - 1] {
        assert!(KllSketch::<NonNanFloat<f32>>::deserialize(&bytes[..length]).is_err());
    }

    let mut with_trailing_data = bytes;
    with_trailing_data.push(0);
    assert!(KllSketch::<NonNanFloat<f32>>::deserialize(&with_trailing_data).is_err());
}

#[test]
fn string_value_rejects_truncated_and_invalid_utf8_payloads() {
    for bytes in [[5, 0, 0, 0, b'a'], [1, 0, 0, 0, 0xff]] {
        let error = String::decode(&mut BytesReader::new(&bytes)).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }
}

fn encode_kll_i64(
    min_item: i64,
    max_item: i64,
    is_level_zero_sorted: bool,
    levels: &[&[i64]],
) -> Vec<u8> {
    const K: u16 = 8;
    const M: u8 = 8;
    const PREAMBLE_INTS_FULL: u8 = 5;
    const SERIAL_VERSION_1: u8 = 1;
    const KLL_FAMILY_ID: u8 = 15;
    const FLAG_LEVEL_ZERO_SORTED: u8 = 1 << 1;

    let num_levels = levels.len();
    let capacity = (K as u32) * (num_levels as u32);
    let num_retained: u32 = levels.iter().map(|level| level.len() as u32).sum();
    let total_weight: u64 = levels
        .iter()
        .enumerate()
        .map(|(level, items)| (items.len() as u64) << level)
        .sum();
    let flags = if is_level_zero_sorted {
        FLAG_LEVEL_ZERO_SORTED
    } else {
        0
    };

    let mut bytes = Vec::new();
    bytes.extend_from_slice(&[PREAMBLE_INTS_FULL, SERIAL_VERSION_1, KLL_FAMILY_ID, flags]);
    bytes.extend_from_slice(&K.to_le_bytes());
    bytes.extend_from_slice(&[M, 0]);
    bytes.extend_from_slice(&total_weight.to_le_bytes());
    bytes.extend_from_slice(&K.to_le_bytes());
    bytes.extend_from_slice(&[num_levels as u8, 0]);

    let mut offset = capacity - num_retained;
    for level in levels {
        bytes.extend_from_slice(&offset.to_le_bytes());
        offset += level.len() as u32;
    }
    bytes.extend_from_slice(&min_item.to_le_bytes());
    bytes.extend_from_slice(&max_item.to_le_bytes());
    for (level_index, level) in levels.iter().enumerate() {
        if level_index == 0 && !is_level_zero_sorted {
            for &item in level.iter().rev() {
                bytes.extend_from_slice(&item.to_le_bytes());
            }
        } else {
            for &item in *level {
                bytes.extend_from_slice(&item.to_le_bytes());
            }
        }
    }
    bytes
}

#[test]
fn test_exact_mode_requires_retained_extrema() {
    for (sorted, items) in [(true, [2, 5, 6, 8]), (false, [5, 2, 8, 6])] {
        for (min, max) in [(1, 8), (2, 9)] {
            let bytes = encode_kll_i64(min, max, sorted, &[&items]);
            let error = KllSketch::<i64>::deserialize(&bytes).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidData);
        }

        for bytes in [
            encode_kll_i64(2, 8, sorted, &[&items]),
            encode_kll_i64(5, 5, sorted, &[&[5, 5]]),
            encode_kll_i64(1, 9, sorted, &[&items, &[3, 7]]),
        ] {
            assert!(KllSketch::<i64>::deserialize(&bytes).is_ok());
        }
    }
}

#[test]
fn test_rejects_retained_items_outside_min_max_bounds() {
    // Unsorted level zero: endpoints `5` and `6` lie inside bounds while interior items `2` or `8`
    // violate them, ensuring the sorted-level endpoint fast path is not used here.
    for bytes in [
        encode_kll_i64(3, 9, false, &[&[5, 2, 8, 6], &[3, 7]]),
        encode_kll_i64(1, 7, false, &[&[5, 2, 8, 6], &[3, 7]]),
        // Claiming level zero is sorted when an interior item is out of order and out of bounds
        // must still be rejected before trusting the endpoint bounds check.
        encode_kll_i64(1, 9, true, &[&[2, 10, 5, 7], &[3, 7]]),
        // Sorted level zero and sorted higher levels violate bounds at their first or last item.
        encode_kll_i64(3, 9, true, &[&[2, 5, 6], &[3, 7]]),
        encode_kll_i64(1, 7, true, &[&[2, 5, 8], &[3, 7]]),
        encode_kll_i64(4, 9, false, &[&[5, 6], &[3, 7]]),
        encode_kll_i64(1, 6, false, &[&[5, 6], &[4, 7]]),
    ] {
        let error = KllSketch::<i64>::deserialize(&bytes).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }
}

#[test]
fn deserialize_frame_returns_remainder_and_rejects_invalid_data() {
    let mut sketch = KllSketch::<String>::default();
    let empty = sketch.serialize();
    sketch.update(String::from("variable length"));
    let populated = sketch.serialize();
    let (decoded_first, decoded_second) = assert_deserialize_frames(
        &empty,
        &populated,
        KllSketch::<String>::deserialize_frame,
        KllSketch::<String>::deserialize_frame,
    );
    assert!(decoded_first.is_empty());
    assert_eq!(decoded_second.total_weight(), 1);
}
