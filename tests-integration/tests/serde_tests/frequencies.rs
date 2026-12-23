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
use std::hash::Hash;

use datasketches::codec::BytesReader;
use datasketches::codec::BytesWriter;
use datasketches::codec::Value;
use datasketches::error::Error;
use datasketches::error::ErrorKind;
use datasketches::frequencies::ErrorType;
use datasketches::frequencies::FrequentItemsSketch;
use googletest::assert_that;
use googletest::prelude::gt;

use crate::assert_deserialize_frames;
use crate::serialization_test_data;

#[derive(Debug, PartialEq, Eq, Hash)]
struct NonCloneSerializableItem(i64);

impl Value for NonCloneSerializableItem {
    fn encode(&self, writer: &mut BytesWriter) {
        self.0.encode(writer);
    }

    fn decode(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        i64::decode(reader).map(Self)
    }
}

#[test]
fn test_non_clone_item_round_trip() {
    let mut sketch = FrequentItemsSketch::<NonCloneSerializableItem>::new(32).unwrap();
    sketch.update_with_weight(NonCloneSerializableItem(1), 2);
    sketch.update_with_weight(NonCloneSerializableItem(2), 5);

    let bytes = sketch.serialize();
    let restored = FrequentItemsSketch::<NonCloneSerializableItem>::deserialize(&bytes).unwrap();

    assert_eq!(restored.total_weight(), sketch.total_weight());
    assert_eq!(restored.estimate(&NonCloneSerializableItem(1)), 2);
    assert_eq!(restored.estimate(&NonCloneSerializableItem(2)), 5);
}

fn check_purged_round_trip<T: Eq + Hash + Value>(make_item: impl Fn(i64) -> T) {
    // Saturating the map with count-1 items makes the purge median 1, which
    // removes every counter while retaining stream and error state.
    let mut sketch = FrequentItemsSketch::<T>::new(256).unwrap();
    for i in 0..193 {
        sketch.update(make_item(i));
    }
    assert!(!sketch.is_empty());
    assert_eq!(sketch.num_retained(), 0);
    assert_eq!(sketch.total_weight(), 193);
    assert_eq!(sketch.maximum_error(), 1);
    assert_eq!(sketch.upper_bound(&make_item(0)), 1);

    let bytes = sketch.serialize();
    assert_eq!(bytes.len(), 4 * size_of::<u64>());
    assert_eq!(bytes[0], 4);
    assert_eq!(bytes[5], 0);
    let mut restored = FrequentItemsSketch::<T>::deserialize(&bytes).unwrap();
    assert!(!restored.is_empty());
    assert_eq!(restored.num_retained(), 0);
    assert_eq!(restored.total_weight(), sketch.total_weight());
    assert_eq!(restored.maximum_error(), sketch.maximum_error());
    assert_eq!(restored.upper_bound(&make_item(0)), 1);
    assert_eq!(restored.serialize(), bytes);

    restored.reset();
    assert!(restored.is_empty());
    assert_eq!(restored.total_weight(), 0);
    assert_eq!(restored.maximum_error(), 0);
    assert_eq!(restored.serialize().len(), 8);
}

#[test]
fn test_longs_purged_round_trip() {
    check_purged_round_trip(|item| item);
}

fn check_purged_compatibility<T: Eq + Hash + Value>(dir: &str, filename: &str) {
    let mut bytes = fs::read(serialization_test_data(dir, filename)).unwrap();
    let sketch = FrequentItemsSketch::<T>::deserialize(&bytes).unwrap();
    assert!(!sketch.is_empty());
    assert_eq!(sketch.num_retained(), 0);
    assert_eq!(sketch.total_weight(), 193);
    assert_eq!(sketch.maximum_error(), 1);
    assert_eq!(sketch.serialize(), bytes);

    bytes.push(0);
    let error = FrequentItemsSketch::<T>::deserialize(&bytes).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

#[test]
fn test_cpp_frequent_longs_purged() {
    check_purged_compatibility::<i64>("cpp_generated_files", "frequent_long_purged_cpp.sk");
}

#[test]
fn test_cpp_frequent_strings_purged() {
    check_purged_compatibility::<String>("cpp_generated_files", "frequent_string_purged_cpp.sk");
}

#[test]
fn test_java_frequent_longs_purged() {
    check_purged_compatibility::<i64>("java_generated_files", "frequent_long_purged_java.sk");
}

#[test]
fn test_java_frequent_strings_purged() {
    check_purged_compatibility::<String>("java_generated_files", "frequent_string_purged_java.sk");
}

#[test]
fn test_go_frequent_longs_purged() {
    check_purged_compatibility::<i64>("go_generated_files", "frequent_long_purged_go.sk");
}

#[test]
fn test_go_frequent_strings_purged() {
    check_purged_compatibility::<String>("go_generated_files", "frequent_string_purged_go.sk");
}

#[test]
fn test_rust_frequent_longs_purged() {
    check_purged_compatibility::<i64>("rust_generated_files", "frequent_long_purged_rust.sk");
}

#[test]
fn test_rust_frequent_strings_purged() {
    check_purged_compatibility::<String>("rust_generated_files", "frequent_string_purged_rust.sk");
}

#[test]
fn test_deserialize_rejects_zero_stream_weight() {
    let mut active_sketch = FrequentItemsSketch::<i64>::new(32).unwrap();
    active_sketch.update_with_weight(7, 3);
    let mut purged_sketch = FrequentItemsSketch::<i64>::new(32).unwrap();
    for item in 0..=(32 * 3 / 4) {
        purged_sketch.update(item);
    }
    for sketch in [active_sketch, purged_sketch] {
        let mut bytes = sketch.serialize();
        bytes[16..24].fill(0);
        let error = FrequentItemsSketch::<i64>::deserialize(&bytes).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }
}

#[test]
fn test_deserialize_rejects_counters_exceeding_stream_weight() {
    let mut sketch = FrequentItemsSketch::<i64>::new(32).unwrap();
    sketch.update(1);
    sketch.update(2);
    let bytes = sketch.serialize();
    for stream_weight in [1, u64::MAX] {
        let mut corrupt = bytes.clone();
        corrupt[16..24].copy_from_slice(&stream_weight.to_le_bytes());
        // The second case would overflow while reconstructing the counters.
        corrupt[32..40].copy_from_slice(&stream_weight.to_le_bytes());
        let error = FrequentItemsSketch::<i64>::deserialize(&corrupt).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }
}

#[test]
fn test_deserialize_rejects_unaccounted_weight_without_purge() {
    let mut sketch = FrequentItemsSketch::<i64>::new(8).unwrap();
    sketch.update(1);
    let mut bytes = sketch.serialize();
    bytes[16..24].copy_from_slice(&2u64.to_le_bytes());
    let error = FrequentItemsSketch::<i64>::deserialize(&bytes).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

#[test]
fn test_deserialize_rejects_duplicate_items() {
    let mut sketch = FrequentItemsSketch::<i64>::new(8).unwrap();
    sketch.update(1);
    sketch.update(2);
    let mut bytes = sketch.serialize();
    bytes.copy_within(48..56, 56);
    for offset in [0u64, 1] {
        bytes[16..24].copy_from_slice(&(2 + offset).to_le_bytes());
        bytes[24..32].copy_from_slice(&offset.to_le_bytes());
        let error = FrequentItemsSketch::<i64>::deserialize(&bytes).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }
}

#[test]
fn test_deserialize_rejects_zero_item_weight() {
    let mut sketch = FrequentItemsSketch::<i64>::new(32).unwrap();
    sketch.update_with_weight(1, 5);
    let mut corrupt = sketch.serialize();
    corrupt[32..40].fill(0);
    let error = FrequentItemsSketch::<i64>::deserialize(&corrupt).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

#[test]
fn test_deserialize_rejects_weights_and_offset_exceeding_stream_weight() {
    let mut active = FrequentItemsSketch::<i64>::new(32).unwrap();
    active.update_with_weight(1, 3);
    active.update_with_weight(2, 4);
    let mut active_corrupt = active.serialize();
    active_corrupt[24..32].copy_from_slice(&1u64.to_le_bytes());

    let mut purged = FrequentItemsSketch::<i64>::new(32).unwrap();
    for item in 0..=(32 * 3 / 4) {
        purged.update(item);
    }
    let mut purged_corrupt = purged.serialize();
    purged_corrupt[24..32].copy_from_slice(&(purged.total_weight() + 1).to_le_bytes());

    for corrupt in [active_corrupt, purged_corrupt] {
        let error = FrequentItemsSketch::<i64>::deserialize(&corrupt).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }
}

#[test]
fn test_deserialize_empty_legacy_flags() {
    let mut bytes = FrequentItemsSketch::<i64>::new(256).unwrap().serialize();
    for flag in [1, 4, 5] {
        bytes[5] = flag;
        assert!(
            FrequentItemsSketch::<i64>::deserialize(&bytes)
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn test_deserialize_rejects_inconsistent_empty_flag() {
    let mut sketch = FrequentItemsSketch::<i64>::new(256).unwrap();
    let mut empty = sketch.serialize();
    empty[5] = 0;
    sketch.update(1);
    let mut nonempty = sketch.serialize();
    nonempty[5] = 5;
    for bytes in [empty, nonempty] {
        let error = FrequentItemsSketch::<i64>::deserialize(&bytes).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }
}

#[test]
fn test_java_frequent_longs_compatibility() {
    let test_cases = [0, 1, 10, 100, 1000, 10000, 100000, 1000000];
    for n in test_cases {
        let filename = format!("frequent_long_n{}_java.sk", n);
        let path = serialization_test_data("java_generated_files", &filename);
        let bytes = fs::read(&path).unwrap();
        let sketch = FrequentItemsSketch::<i64>::deserialize(&bytes).unwrap();
        assert_eq!(sketch.is_empty(), n == 0);
        if n > 10 {
            assert_that!(sketch.maximum_error(), gt(0));
        } else {
            assert_eq!(sketch.maximum_error(), 0);
        }
        assert_eq!(sketch.total_weight(), n);
    }
}

#[test]
fn test_java_frequent_strings_compatibility() {
    for n in [0, 1, 10, 100, 1000, 10000, 100000, 1000000] {
        let filename = format!("frequent_string_n{n}_java.sk");
        let path = serialization_test_data("java_generated_files", &filename);
        let bytes = fs::read(&path).unwrap();
        let sketch = FrequentItemsSketch::<String>::deserialize(&bytes).unwrap();
        assert_eq!(sketch.is_empty(), n == 0);
        if n > 10 {
            assert_that!(sketch.maximum_error(), gt(0));
        } else {
            assert_eq!(sketch.maximum_error(), 0);
        }
        assert_eq!(sketch.total_weight(), n);
    }
}

#[test]
fn test_java_frequent_strings_ascii() {
    let path = serialization_test_data("java_generated_files", "frequent_string_ascii_java.sk");
    let bytes = fs::read(&path).unwrap();
    let sketch = FrequentItemsSketch::<String>::deserialize(&bytes).unwrap();
    assert!(!sketch.is_empty());
    assert_eq!(sketch.maximum_error(), 0);
    assert_eq!(sketch.total_weight(), 10);
    assert_eq!(
        sketch.estimate(&"aaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string()),
        1
    );
    assert_eq!(
        sketch.estimate(&"bbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string()),
        2
    );
    assert_eq!(
        sketch.estimate(&"ccccccccccccccccccccccccccccc".to_string()),
        3
    );
    assert_eq!(
        sketch.estimate(&"ddddddddddddddddddddddddddddd".to_string()),
        4
    );
}

#[test]
fn test_java_frequent_strings_utf8() {
    let path = serialization_test_data("java_generated_files", "frequent_string_utf8_java.sk");
    let bytes = fs::read(&path).unwrap();
    let sketch = FrequentItemsSketch::<String>::deserialize(&bytes).unwrap();
    assert!(!sketch.is_empty());
    assert_eq!(sketch.maximum_error(), 0);
    assert_eq!(sketch.total_weight(), 28);
    assert_eq!(sketch.estimate(&"абвгд".to_string()), 1);
    assert_eq!(sketch.estimate(&"еёжзи".to_string()), 2);
    assert_eq!(sketch.estimate(&"йклмн".to_string()), 3);
    assert_eq!(sketch.estimate(&"опрст".to_string()), 4);
    assert_eq!(sketch.estimate(&"уфхцч".to_string()), 5);
    assert_eq!(sketch.estimate(&"шщъыь".to_string()), 6);
    assert_eq!(sketch.estimate(&"эюя".to_string()), 7);
}

#[test]
fn test_cpp_frequent_longs_compatibility() {
    let test_cases = [0, 1, 10, 100, 1000, 10000, 100000, 1000000];
    for n in test_cases {
        let filename = format!("frequent_long_n{}_cpp.sk", n);
        let path = serialization_test_data("cpp_generated_files", &filename);
        let bytes = fs::read(&path).unwrap();
        let sketch = FrequentItemsSketch::<i64>::deserialize(&bytes);
        if cfg!(windows) {
            if let Err(err) = sketch {
                assert_eq!(err.kind(), ErrorKind::InvalidData);
                continue;
            }
        }
        let sketch = sketch.unwrap();
        assert_eq!(sketch.is_empty(), n == 0);
        if n > 10 {
            assert_that!(sketch.maximum_error(), gt(0));
        } else {
            assert_eq!(sketch.maximum_error(), 0);
        }
        assert_eq!(sketch.total_weight(), n);
    }
}

#[test]
fn test_cpp_frequent_strings_compatibility() {
    let test_cases = [0, 1, 10, 100, 1000, 10000, 100000, 1000000];
    for n in test_cases {
        let filename = format!("frequent_string_n{}_cpp.sk", n);
        let path = serialization_test_data("cpp_generated_files", &filename);
        let bytes = fs::read(&path).unwrap();
        let sketch = FrequentItemsSketch::<String>::deserialize(&bytes).unwrap();
        assert_eq!(sketch.is_empty(), n == 0);
        if n > 10 {
            assert_that!(sketch.maximum_error(), gt(0));
        } else {
            assert_eq!(sketch.maximum_error(), 0);
        }
        assert_eq!(sketch.total_weight(), n);
    }
}

#[test]
fn test_cpp_frequent_strings_ascii() {
    let path = serialization_test_data("cpp_generated_files", "frequent_string_ascii_cpp.sk");
    let bytes = fs::read(&path).unwrap();
    let sketch = FrequentItemsSketch::<String>::deserialize(&bytes).unwrap();
    assert!(!sketch.is_empty());
    assert_eq!(sketch.maximum_error(), 0);
    assert_eq!(sketch.total_weight(), 10);
    assert_eq!(
        sketch.estimate(&"aaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string()),
        1
    );
    assert_eq!(
        sketch.estimate(&"bbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string()),
        2
    );
    assert_eq!(
        sketch.estimate(&"ccccccccccccccccccccccccccccc".to_string()),
        3
    );
    assert_eq!(
        sketch.estimate(&"ddddddddddddddddddddddddddddd".to_string()),
        4
    );
}

#[test]
fn test_cpp_frequent_strings_utf8() {
    let path = serialization_test_data("cpp_generated_files", "frequent_string_utf8_cpp.sk");
    let bytes = fs::read(&path).unwrap();
    let sketch = FrequentItemsSketch::<String>::deserialize(&bytes).unwrap();
    assert!(!sketch.is_empty());
    assert_eq!(sketch.maximum_error(), 0);
    assert_eq!(sketch.total_weight(), 28);
    assert_eq!(sketch.estimate(&"абвгд".to_string()), 1);
    assert_eq!(sketch.estimate(&"еёжзи".to_string()), 2);
    assert_eq!(sketch.estimate(&"йклмн".to_string()), 3);
    assert_eq!(sketch.estimate(&"опрст".to_string()), 4);
    assert_eq!(sketch.estimate(&"уфхцч".to_string()), 5);
    assert_eq!(sketch.estimate(&"шщъыь".to_string()), 6);
    assert_eq!(sketch.estimate(&"эюя".to_string()), 7);
}

#[test]
fn test_go_frequent_longs_compatibility() {
    let test_cases = [0, 1, 10, 100, 1000, 10000, 100000, 1000000];
    for n in test_cases {
        let filename = format!("frequent_long_n{n}_go.sk");
        let path = serialization_test_data("go_generated_files", &filename);
        let bytes = fs::read(&path).unwrap();
        let sketch = FrequentItemsSketch::<i64>::deserialize(&bytes).unwrap();
        assert_eq!(sketch.is_empty(), n == 0);
        if n > 10 {
            assert_that!(sketch.maximum_error(), gt(0));
        } else {
            assert_eq!(sketch.maximum_error(), 0);
        }
        assert_eq!(sketch.total_weight(), n);
    }
}

#[test]
fn test_go_frequent_strings_compatibility() {
    let test_cases = [0, 1, 10, 100, 1000, 10000, 100000, 1000000];
    for n in test_cases {
        let filename = format!("frequent_string_n{n}_go.sk");
        let path = serialization_test_data("go_generated_files", &filename);
        let bytes = fs::read(&path).unwrap();
        let sketch = FrequentItemsSketch::<String>::deserialize(&bytes).unwrap();
        assert_eq!(sketch.is_empty(), n == 0);
        if n > 10 {
            assert_that!(sketch.maximum_error(), gt(0));
        } else {
            assert_eq!(sketch.maximum_error(), 0);
        }
        assert_eq!(sketch.total_weight(), n);
    }
}

#[test]
fn test_go_frequent_strings_ascii() {
    let path = serialization_test_data("go_generated_files", "frequent_string_ascii_go.sk");
    let bytes = fs::read(&path).unwrap();
    let sketch = FrequentItemsSketch::<String>::deserialize(&bytes).unwrap();
    assert!(!sketch.is_empty());
    assert_eq!(sketch.maximum_error(), 0);
    assert_eq!(sketch.total_weight(), 10);
    assert_eq!(
        sketch.estimate(&"aaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string()),
        1
    );
    assert_eq!(
        sketch.estimate(&"bbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string()),
        2
    );
    assert_eq!(
        sketch.estimate(&"ccccccccccccccccccccccccccccc".to_string()),
        3
    );
    assert_eq!(
        sketch.estimate(&"ddddddddddddddddddddddddddddd".to_string()),
        4
    );
}

#[test]
fn test_go_frequent_strings_utf8() {
    let path = serialization_test_data("go_generated_files", "frequent_string_utf8_go.sk");
    let bytes = fs::read(&path).unwrap();
    let sketch = FrequentItemsSketch::<String>::deserialize(&bytes).unwrap();
    assert!(!sketch.is_empty());
    assert_eq!(sketch.maximum_error(), 0);
    assert_eq!(sketch.total_weight(), 28);
    assert_eq!(sketch.estimate(&"абвгд".to_string()), 1);
    assert_eq!(sketch.estimate(&"еёжзи".to_string()), 2);
    assert_eq!(sketch.estimate(&"йклмн".to_string()), 3);
    assert_eq!(sketch.estimate(&"опрст".to_string()), 4);
    assert_eq!(sketch.estimate(&"уфхцч".to_string()), 5);
    assert_eq!(sketch.estimate(&"шщъыь".to_string()), 6);
    assert_eq!(sketch.estimate(&"эюя".to_string()), 7);
}

fn assert_frequent_round_trip<T>(sketch: &FrequentItemsSketch<T>, bytes: &[u8])
where
    T: Value + Clone + Hash + Ord + std::fmt::Debug,
{
    if sketch.num_retained() <= 1 {
        assert_eq!(sketch.serialize(), bytes);
    }

    let reserialized = sketch.serialize();
    let restored = FrequentItemsSketch::<T>::deserialize(&reserialized).unwrap();
    assert_eq!(restored.is_empty(), sketch.is_empty());
    assert_eq!(restored.lg_max_map_size(), sketch.lg_max_map_size());
    assert_eq!(restored.lg_cur_map_size(), sketch.lg_cur_map_size());
    assert_eq!(restored.total_weight(), sketch.total_weight());
    assert_eq!(restored.maximum_error(), sketch.maximum_error());
    assert_eq!(restored.num_retained(), sketch.num_retained());

    let mut expected_rows: Vec<_> = sketch
        .frequent_items(ErrorType::NoFalseNegatives)
        .into_iter()
        .map(|row| {
            (
                row.item().clone(),
                row.estimate(),
                row.lower_bound(),
                row.upper_bound(),
            )
        })
        .collect();
    expected_rows.sort_by(|left, right| left.0.cmp(&right.0));

    let mut actual_rows: Vec<_> = restored
        .frequent_items(ErrorType::NoFalseNegatives)
        .into_iter()
        .map(|row| {
            (
                row.item().clone(),
                row.estimate(),
                row.lower_bound(),
                row.upper_bound(),
            )
        })
        .collect();
    actual_rows.sort_by(|left, right| left.0.cmp(&right.0));

    assert_eq!(actual_rows, expected_rows);
}

#[test]
fn test_rust_frequent_longs_compatibility() {
    for n in [0, 1, 10, 100, 1000, 10000, 100000, 1000000] {
        let filename = format!("frequent_long_n{n}_rust.sk");
        let path = serialization_test_data("rust_generated_files", &filename);
        let bytes = fs::read(&path).unwrap();
        let sketch = FrequentItemsSketch::<i64>::deserialize(&bytes).unwrap();
        assert_eq!(sketch.is_empty(), n == 0);
        if n > 10 {
            assert_that!(sketch.maximum_error(), gt(0));
        } else {
            assert_eq!(sketch.maximum_error(), 0);
            for item in 1..=(n as i64) {
                assert_eq!(sketch.estimate(&item), 1, "{filename}: item {item}");
            }
        }
        assert_eq!(sketch.total_weight(), n);
        assert_frequent_round_trip(&sketch, &bytes);
    }
}

#[test]
fn test_rust_frequent_strings_compatibility() {
    for n in [0, 1, 10, 100, 1000, 10000, 100000, 1000000] {
        let filename = format!("frequent_string_n{n}_rust.sk");
        let path = serialization_test_data("rust_generated_files", &filename);
        let bytes = fs::read(&path).unwrap();
        let sketch = FrequentItemsSketch::<String>::deserialize(&bytes).unwrap();
        assert_eq!(sketch.is_empty(), n == 0);
        if n > 10 {
            assert_that!(sketch.maximum_error(), gt(0));
        } else {
            assert_eq!(sketch.maximum_error(), 0);
            for item in 1..=n {
                assert_eq!(
                    sketch.estimate(&item.to_string()),
                    1,
                    "{filename}: item {item}"
                );
            }
        }
        assert_eq!(sketch.total_weight(), n);
        assert_frequent_round_trip(&sketch, &bytes);
    }
}

#[test]
fn test_rust_frequent_strings_ascii() {
    let path = serialization_test_data("rust_generated_files", "frequent_string_ascii_rust.sk");
    let bytes = fs::read(&path).unwrap();
    let sketch = FrequentItemsSketch::<String>::deserialize(&bytes).unwrap();
    assert!(!sketch.is_empty());
    assert_eq!(sketch.maximum_error(), 0);
    assert_eq!(sketch.total_weight(), 10);
    assert_eq!(
        sketch.estimate(&"aaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string()),
        1
    );
    assert_eq!(
        sketch.estimate(&"bbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string()),
        2
    );
    assert_eq!(
        sketch.estimate(&"ccccccccccccccccccccccccccccc".to_string()),
        3
    );
    assert_eq!(
        sketch.estimate(&"ddddddddddddddddddddddddddddd".to_string()),
        4
    );
    assert_frequent_round_trip(&sketch, &bytes);
}

#[test]
fn test_rust_frequent_strings_utf8() {
    let path = serialization_test_data("rust_generated_files", "frequent_string_utf8_rust.sk");
    let bytes = fs::read(&path).unwrap();
    let sketch = FrequentItemsSketch::<String>::deserialize(&bytes).unwrap();
    assert!(!sketch.is_empty());
    assert_eq!(sketch.maximum_error(), 0);
    assert_eq!(sketch.total_weight(), 28);
    assert_eq!(sketch.estimate(&"абвгд".to_string()), 1);
    assert_eq!(sketch.estimate(&"еёжзи".to_string()), 2);
    assert_eq!(sketch.estimate(&"йклмн".to_string()), 3);
    assert_eq!(sketch.estimate(&"опрст".to_string()), 4);
    assert_eq!(sketch.estimate(&"уфхцч".to_string()), 5);
    assert_eq!(sketch.estimate(&"шщъыь".to_string()), 6);
    assert_eq!(sketch.estimate(&"эюя".to_string()), 7);
    assert_frequent_round_trip(&sketch, &bytes);
}

#[test]
fn test_deserialize_rejects_invalid_map_sizes() {
    let empty = FrequentItemsSketch::<i64>::new(32).unwrap().serialize();
    let mut nonempty_sketch = FrequentItemsSketch::<i64>::new(32).unwrap();
    nonempty_sketch.update(1);
    let nonempty = nonempty_sketch.serialize();

    for (mut bytes, lg_max, lg_cur) in [(empty.clone(), 222, 3), (nonempty, 200, 3), (empty, 10, 1)]
    {
        bytes[3] = lg_max;
        bytes[4] = lg_cur;
        assert_eq!(
            FrequentItemsSketch::<i64>::deserialize(&bytes)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
    }
}

#[test]
fn test_deserialize_empty_header_does_not_allocate_declared_map() {
    let mut bytes = FrequentItemsSketch::<i64>::new(1usize << 30)
        .unwrap()
        .serialize();
    bytes[4] = 30;
    let restored = FrequentItemsSketch::<i64>::deserialize(&bytes).unwrap();
    assert!(restored.is_empty());
    assert_eq!(restored.lg_max_map_size(), 30);
    assert_eq!(restored.lg_cur_map_size(), 3);
}

#[test]
fn test_deserialize_requires_reachable_map_size_without_purge() {
    for (active_items, lg_cur) in [(1, 30), (6, 4)] {
        let mut sketch = FrequentItemsSketch::<i64>::new(1 << lg_cur).unwrap();
        for item in 0..active_items {
            sketch.update(item);
        }
        let mut bytes = sketch.serialize();
        bytes[4] = lg_cur;
        let error = FrequentItemsSketch::<i64>::deserialize(&bytes).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }

    let mut sketch = FrequentItemsSketch::<i64>::new(16).unwrap();
    for item in 0..7 {
        sketch.update(item);
    }
    let restored = FrequentItemsSketch::<i64>::deserialize(&sketch.serialize()).unwrap();
    assert_eq!(restored.lg_cur_map_size(), 4);
    assert_eq!(restored.num_retained(), 7);
}

#[test]
fn test_deserialize_purged_map_grows_lazily() {
    let mut sketch = FrequentItemsSketch::<i64>::new(8).unwrap();
    for item in 0..7 {
        sketch.update(item);
    }
    let mut bytes = sketch.serialize();
    assert_eq!(bytes.len(), 32);
    bytes[3] = 30;
    bytes[4] = 30;
    bytes[16..24].copy_from_slice(&1u64.to_le_bytes());

    let mut restored = FrequentItemsSketch::<i64>::deserialize(&bytes).unwrap();
    assert_eq!(restored.lg_cur_map_size(), 30);
    assert_eq!(restored.current_map_capacity(), (1usize << 30) * 3 / 4);
    assert_eq!(restored.serialize(), bytes);

    for item in 0..7 {
        restored.update(item);
    }
    let mut other = FrequentItemsSketch::new(8).unwrap();
    other.update(0);
    other.update(7);
    restored.merge(&other);
    assert_eq!(restored.total_weight(), 10);
    assert_eq!(restored.maximum_error(), 1);
    assert_eq!(restored.num_retained(), 8);
    assert_eq!(restored.lower_bound(&0), 2);
    assert_eq!(restored.lower_bound(&7), 1);
    assert_eq!(restored.lg_cur_map_size(), 30);
    assert_eq!(restored.serialize()[4], 30);
}

#[test]
fn test_deserialize_rejects_lg_cur_inconsistent_with_num_active() {
    let mut sketch = FrequentItemsSketch::<i64>::new(32).unwrap();
    sketch.update(1);
    let mut bytes = sketch.serialize();
    bytes[8..12].copy_from_slice(&100u32.to_le_bytes());
    assert!(FrequentItemsSketch::<i64>::deserialize(&bytes).is_err());
}

#[test]
fn test_deserialize_rejects_num_active_exceeding_payload() {
    let mut sketch = FrequentItemsSketch::<i64>::new(32).unwrap();
    sketch.update(1);
    let mut bytes = sketch.serialize();
    bytes[3] = 30;
    bytes[4] = 30;
    bytes[8..12].copy_from_slice(&700_000_000u32.to_le_bytes());
    assert!(FrequentItemsSketch::<i64>::deserialize(&bytes).is_err());
}

#[test]
fn deserialize_frame_returns_remainder_and_rejects_invalid_data() {
    let mut sketch = FrequentItemsSketch::<String>::new(64).unwrap();
    let mut first = sketch.serialize();
    sketch.update("variable length".into());
    let second = sketch.serialize();
    let (decoded_first, decoded_second) = assert_deserialize_frames(
        &first,
        &second,
        FrequentItemsSketch::<String>::deserialize_frame,
        FrequentItemsSketch::<String>::deserialize_frame,
    );
    assert!(decoded_first.is_empty());
    assert_eq!(decoded_second.total_weight(), 1);

    first.push(0);
    let err = FrequentItemsSketch::<String>::deserialize(&first).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
}
