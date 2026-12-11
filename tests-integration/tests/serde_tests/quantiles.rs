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

use std::cmp::Ordering;
use std::fmt::Debug;
use std::fs;

use datasketches::codec::BytesReader;
use datasketches::codec::BytesWriter;
use datasketches::common::SearchCriteria;
use datasketches::error::Error;
use datasketches::error::ErrorKind;
use datasketches::quantiles::QuantilesDeserializer;
use datasketches::quantiles::QuantilesFloat;
use datasketches::quantiles::QuantilesSketch;
use datasketches::quantiles::QuantilesValue;

use crate::assert_deserialize_frames;
use crate::serialization_test_data;

#[derive(Debug, Clone)]
struct NumericString(String);

impl Ord for NumericString {
    fn cmp(&self, other: &Self) -> Ordering {
        let parse = |value: &str| value.trim_start().parse::<u64>().unwrap();
        parse(&self.0).cmp(&parse(&other.0))
    }
}

impl PartialEq for NumericString {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for NumericString {}

impl PartialOrd for NumericString {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl QuantilesValue for NumericString {
    fn serialized_size(&self) -> usize {
        self.0.serialized_size()
    }

    fn serialize_value(&self, writer: &mut BytesWriter) {
        self.0.serialize_value(writer);
    }

    fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        String::deserialize_value(reader).map(Self)
    }
}

fn check_snapshots<T: QuantilesValue + Ord + Debug>(item_type: &str, item: impl Fn(u64) -> T) {
    for language in ["cpp", "java", "rust"] {
        for n in [0, 1, 10, 100, 1_000, 10_000, 100_000, 1_000_000] {
            let filename = format!("quantiles_{item_type}_n{n}_{language}.sk");
            let path = serialization_test_data(&format!("{language}_generated_files"), &filename);
            let bytes = fs::read(path).unwrap();
            let sketch = QuantilesSketch::<T>::deserialize(&bytes)
                .unwrap_or_else(|error| panic!("{filename}: {error}"));
            if matches!(language, "cpp" | "rust") {
                assert_eq!(sketch.serialize(), bytes, "{filename}");
            }

            assert_eq!(sketch.k(), 128, "{filename}");
            assert_eq!(sketch.is_estimation_mode(), n >= 256, "{filename}");
            assert_eq!(sketch.total_weight(), n, "{filename}");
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

            // Each sample's weight is the length of its block in the ascending input stream.
            let mut retained: Vec<_> = sketch.iter().collect();
            retained.sort_unstable_by_key(|&(value, _)| value);
            let mut total_weight = 0;
            for (value, weight) in retained {
                let first = total_weight + 1;
                total_weight += weight;
                assert!(
                    &item(first) <= value && value <= &item(total_weight),
                    "{filename}: {value:?} outside {first}..={total_weight}",
                );
            }
            assert_eq!(total_weight, n, "{filename}");
        }
    }
}

#[test]
fn reads_double_snapshots() {
    check_snapshots("double", |i| QuantilesFloat::<f64>::new(i as f64).unwrap());
}

#[test]
fn reads_numeric_string_snapshots() {
    check_snapshots("string", |i| NumericString(i.to_string()));
}

fn compact_i64(flags: u8, n: u64, min: i64, max: i64, retained: &[i64]) -> Vec<u8> {
    let mut bytes = vec![2, 3, 8, flags, 2, 0, 0, 0]; // v3, Classic Quantiles, k = 2
    bytes.extend_from_slice(&n.to_le_bytes());
    bytes.extend_from_slice(&min.to_le_bytes());
    bytes.extend_from_slice(&max.to_le_bytes());
    for value in retained {
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    bytes
}

#[test]
fn writes_sorted_base_items_then_levels_by_weight() {
    let mut sketch = QuantilesSketch::<i64>::new(2).unwrap();
    // Both sampling offsets retain the same items from these repeated values.
    for item in [1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 6, 4, 5] {
        sketch.update(item);
    }

    assert_eq!(
        sketch.serialize(),
        compact_i64(0x18, 15, 1, 6, &[4, 5, 6, 3, 3, 1, 2])
    );
}

#[test]
fn reads_unordered_java_strings_in_numeric_order() {
    // Java compact image with items in insertion order: "10", "2", "1".
    let bytes = [
        2, 3, 8, 8, 128, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, // preamble
        1, 0, 0, 0, b'1', 2, 0, 0, 0, b'1', b'0', // min and max
        2, 0, 0, 0, b'1', b'0', 1, 0, 0, 0, b'2', 1, 0, 0, 0, b'1',
    ];
    let sketch = QuantilesSketch::<NumericString>::deserialize(&bytes).unwrap();
    // Rank 0.75 distinguishes numeric, lexicographic, and insertion order.
    assert_eq!(
        sketch.quantile(0.75, SearchCriteria::Inclusive).unwrap(),
        Some(NumericString("10".into())),
    );
}

#[test]
fn rejects_invalid_extrema_or_retained_items() {
    for bytes in [
        compact_i64(0x18, 1, 3, 1, &[2]), // minimum exceeds maximum
        compact_i64(0x18, 11, 1, 11, &[10, 9, 11, 3, 7]), // base marked ordered
        compact_i64(0x08, 11, 1, 11, &[10, 9, 11, 7, 3]), // unordered higher level
        compact_i64(0x08, 11, 1, 11, &[10, 12, 9, 3, 7]), // interior base item above the max
        compact_i64(0x18, 2, 1, 3, &[1, 1]), // exact sketch missing its maximum
        compact_i64(0x18, 2, 1, 3, &[3, 3]), // exact sketch missing its minimum
    ] {
        let error = QuantilesSketch::<i64>::deserialize(&bytes).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }
}

#[test]
fn rejects_invalid_headers_and_payload_lengths() {
    let bytes = compact_i64(0x18, 1, 2, 2, &[2]);
    for (offset, value) in [(0, 1), (1, 2), (2, 15), (3, 0x19), (4, 3)] {
        let mut invalid = bytes.clone();
        invalid[offset] = value;
        let error = QuantilesSketch::<i64>::deserialize(&invalid).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }

    let zero_weight = compact_i64(0x18, 0, 2, 2, &[]);
    let error = QuantilesSketch::<i64>::deserialize(&zero_weight).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);

    for end in [7, 15, bytes.len() - 1] {
        let error = QuantilesSketch::<i64>::deserialize(&bytes[..end]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }

    let mut trailing = bytes;
    trailing.push(0);
    let error = QuantilesSketch::<i64>::deserialize(&trailing).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

#[test]
fn reads_the_empty_java_direct_compact_preamble() {
    let bytes = [2, 3, 8, 0x0e, 128, 0, 0, 0];
    let sketch = QuantilesSketch::<QuantilesFloat<f64>>::deserialize(&bytes).unwrap();
    assert!(sketch.is_empty());
    assert_eq!(sketch.k(), 128);
}

fn java_doubles_image(flags: u8, k: u16, total_weight: u64, payload: &[f64]) -> Vec<u8> {
    let mut bytes = vec![2, 3, 8, flags];
    bytes.extend_from_slice(&k.to_le_bytes());
    bytes.extend_from_slice(&[0, 0]);
    bytes.extend_from_slice(&total_weight.to_le_bytes());
    bytes.extend(payload.iter().flat_map(|value| value.to_le_bytes()));
    bytes
}

fn retained_doubles(sketch: &QuantilesSketch<QuantilesFloat<f64>>) -> Vec<(f64, u64)> {
    let mut items: Vec<_> = sketch
        .iter()
        .map(|(item, weight)| (item.into_inner(), weight))
        .collect();
    items.sort_unstable_by(|left, right| left.0.total_cmp(&right.0));
    items
}

#[test]
fn default_deserialize_rejects_noncompact_images() {
    fn check_compact_only<T: QuantilesValue + Ord + Debug>(images: [&[u8]; 2], item: T) {
        for image in images {
            let error = QuantilesSketch::<T>::deserialize(image).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidData);
            let error = QuantilesSketch::<T>::deserialize_frame(image).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidData);
        }

        let mut sketch = QuantilesSketch::new(2).unwrap();
        sketch.update(item);
        let restored = QuantilesSketch::<T>::deserialize(&sketch.serialize()).unwrap();
        assert_eq!(restored.min_item(), sketch.min_item());
    }

    let empty = [1, 3, 8, 0x04, 2, 0, 0, 0];
    // The same eight bytes encode the length-prefixed string "ABCD".
    let value = f64::from_le_bytes([4, 0, 0, 0, b'A', b'B', b'C', b'D']);
    let nonempty = java_doubles_image(0, 2, 1, &[value, value, value, 0.0, 0.0, 0.0]);
    let sketch = QuantilesSketch::<QuantilesFloat<f64>>::deserialize_with(
        &empty,
        QuantilesDeserializer::doubles(),
    )
    .unwrap();
    assert!(sketch.is_empty());
    let sketch = QuantilesSketch::<QuantilesFloat<f64>>::deserialize_with(
        &nonempty,
        QuantilesDeserializer::doubles(),
    )
    .unwrap();
    assert_eq!(retained_doubles(&sketch), [(value, 1)]);

    let images = [&empty[..], &nonempty[..]];
    check_compact_only(images, QuantilesFloat::<f64>::new(value).unwrap());
    check_compact_only(images, 42_i64);
    check_compact_only(images, String::from("ABCD"));
    check_compact_only(images, QuantilesFloat::<f32>::new(42.0).unwrap());
}

#[test]
fn reads_java_doubles_across_an_empty_level() {
    // Java writes both images for a sketch fed four 1s and four 3s.
    let compact = java_doubles_image(0x1a, 2, 8, &[1.0, 3.0, 1.0, 3.0]);
    let noncompact = java_doubles_image(
        0,
        2,
        8,
        &[
            1.0, 3.0, // extrema
            0.0, 0.0, 0.0, 0.0, // empty base
            1.0, 1.0, // unused level
            1.0, 3.0, // weight 4
        ],
    );
    let sketch = QuantilesSketch::<QuantilesFloat<f64>>::deserialize(&compact).unwrap();
    assert_eq!(retained_doubles(&sketch), [(1.0, 4), (3.0, 4)]);
    for bytes in [&compact, &noncompact] {
        let sketch = QuantilesSketch::<QuantilesFloat<f64>>::deserialize_with(
            bytes,
            QuantilesDeserializer::doubles(),
        )
        .unwrap();
        assert_eq!(sketch.total_weight(), 8);
        assert_eq!(retained_doubles(&sketch), [(1.0, 4), (3.0, 4)]);
    }

    // The unused level starts at byte 64 and occupies two double slots.
    let mut missing_level = noncompact;
    missing_level.drain(64..80);
    let error = QuantilesSketch::<QuantilesFloat<f64>>::deserialize_with(
        &missing_level,
        QuantilesDeserializer::doubles(),
    )
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

#[test]
fn reads_java_doubles_with_a_partially_filled_base_after_compaction() {
    // Java writes this image after eight 1s, eight 3s, and a 5.
    let bytes = java_doubles_image(
        0,
        4,
        17,
        &[
            1.0, 5.0, // extrema
            5.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, // base
            1.0, 1.0, 1.0, 1.0, // unused level
            1.0, 1.0, 3.0, 3.0, // weight 4
        ],
    );
    let sketch = QuantilesSketch::<QuantilesFloat<f64>>::deserialize_with(
        &bytes,
        QuantilesDeserializer::doubles(),
    )
    .unwrap();
    assert_eq!(sketch.total_weight(), 17);
    assert_eq!(
        retained_doubles(&sketch),
        [(1.0, 4), (1.0, 4), (3.0, 4), (3.0, 4), (5.0, 1)]
    );
}

#[test]
fn reads_java_doubles_with_a_padded_exact_base() {
    // Java reserves eight base slots for these five inputs at k = 8.
    // NaNs in the unused slots must be skipped.
    let mut payload = [
        -7.0,
        13.0, // extrema
        13.0,
        -7.0,
        9.0,
        4.0,
        2.0, // retained items
        f64::NAN,
        f64::NAN,
        f64::NAN, // unused slots
    ];
    let bytes = java_doubles_image(0, 8, 5, &payload);
    let sketch = QuantilesSketch::<QuantilesFloat<f64>>::deserialize_with(
        &bytes,
        QuantilesDeserializer::doubles(),
    )
    .unwrap();
    let mut items: Vec<_> = sketch.iter().map(|(item, _)| item.into_inner()).collect();
    items.sort_unstable_by(f64::total_cmp);
    assert_eq!(items, [-7.0, 2.0, 4.0, 9.0, 13.0]);

    payload[6] = f64::NAN; // Last retained item, before the three unused slots.
    let bytes = java_doubles_image(0, 8, 5, &payload);
    let error = QuantilesSketch::<QuantilesFloat<f64>>::deserialize_with(
        &bytes,
        QuantilesDeserializer::doubles(),
    )
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

#[test]
fn rejects_noncompact_doubles_with_weight_above_i64_max() {
    let total_weight = i64::MAX as u64 + 1;
    // At k = 2, this weight needs two extrema, four base slots, and 62 levels of two slots.
    let bytes = java_doubles_image(0, 2, total_weight, &[0.0; 130]);
    let error = QuantilesSketch::<QuantilesFloat<f64>>::deserialize_with(
        &bytes,
        QuantilesDeserializer::doubles(),
    )
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

#[test]
fn deserialize_frame_returns_remainder_and_rejects_invalid_data() {
    let empty = QuantilesSketch::<QuantilesFloat<f64>>::default().serialize();
    let populated = java_doubles_image(0, 2, 1, &[1.0, 1.0, 1.0, 0.0, 0.0, 0.0]);
    let (decoded_first, decoded_second) = assert_deserialize_frames(
        &empty,
        &populated,
        QuantilesSketch::<QuantilesFloat<f64>>::deserialize_frame,
        |bytes| {
            QuantilesSketch::<QuantilesFloat<f64>>::deserialize_frame_with(
                bytes,
                QuantilesDeserializer::doubles(),
            )
        },
    );
    assert!(decoded_first.is_empty());
    assert_eq!(decoded_second.total_weight(), 1);
}
