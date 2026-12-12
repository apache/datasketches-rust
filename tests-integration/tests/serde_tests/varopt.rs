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

use datasketches::error::ErrorKind;
use datasketches::varopt::VarOptSketch;
use datasketches::varopt::VarOptUnion;

use crate::serialization_test_data;

const LANGUAGES: [&str; 4] = ["cpp", "go", "java", "rust"];

fn snapshot(language: &str, stem: &str) -> Vec<u8> {
    let path = serialization_test_data(
        &format!("{language}_generated_files"),
        &format!("varopt_{stem}_{language}.sk"),
    );
    fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

#[test]
fn unit_weight_sketches_preserve_stream_counts_and_samples() {
    for language in LANGUAGES {
        for n in [0, 1, 10, 100, 1_000, 10_000, 100_000, 1_000_000] {
            let bytes = snapshot(language, &format!("sketch_long_n{n}"));
            let sketch = VarOptSketch::<i64>::deserialize(&bytes)
                .unwrap_or_else(|error| panic!("{language} n={n}: {error}"));

            assert_eq!(sketch.k(), 32);
            assert_eq!(sketch.num_inputs_seen(), n);
            assert_eq!(sketch.num_retained(), n.min(32) as usize);
            assert_eq!(sketch.total_weight(), n as f64);
            assert_eq!(sketch.is_empty(), n == 0);
            assert_eq!(sketch.is_estimation_mode(), n > 32);
            if n <= 32 {
                let mut items: Vec<_> = sketch
                    .iter()
                    .map(|(&item, weight)| (item, weight))
                    .collect();
                items.sort_unstable_by_key(|&(item, _)| item);
                assert_eq!(
                    items,
                    (1..=n as i64).map(|item| (item, 1.0)).collect::<Vec<_>>(),
                    "{language} n={n}"
                );
            } else {
                for (&item, weight) in sketch.iter() {
                    assert!((1..=n as i64).contains(&item));
                    assert_eq!(weight, n as f64 / 32.0);
                }
            }

            assert_eq!(sketch.serialize(), bytes, "{language} n={n}");
        }
    }
}

#[test]
fn exact_string_sketches_preserve_each_item_and_weight() {
    for language in LANGUAGES {
        let bytes = snapshot(language, "sketch_string_exact");
        let sketch = VarOptSketch::<String>::deserialize(&bytes)
            .unwrap_or_else(|error| panic!("{language}: {error}"));

        assert_eq!(sketch.k(), 1024);
        assert_eq!(sketch.num_inputs_seen(), 200);
        assert_eq!(sketch.num_retained(), 200);
        assert!(!sketch.is_estimation_mode());
        let mut expected: BTreeMap<_, _> = (1..=200)
            .map(|i| (i.to_string(), 1000.0 / f64::from(i)))
            .collect();
        for (item, weight) in sketch.iter() {
            assert_eq!(
                Some(weight),
                expected.remove(item),
                "{language}: item {item}"
            );
        }
        assert!(
            expected.is_empty(),
            "{language}: missing samples {expected:?}"
        );

        assert_eq!(sketch.serialize(), bytes, "{language}");
    }
}

#[test]
fn sampled_sketches_preserve_heavy_weights_and_reservoir_weight() {
    for language in LANGUAGES {
        let bytes = snapshot(language, "sketch_long_sampling");
        let sketch = VarOptSketch::<i64>::deserialize(&bytes)
            .unwrap_or_else(|error| panic!("{language}: {error}"));

        assert_eq!(sketch.k(), 1024);
        assert_eq!(sketch.num_inputs_seen(), 2003);
        assert_eq!(sketch.num_retained(), 1024);
        assert!(sketch.is_estimation_mode());
        assert_eq!(sketch.total_weight(), 332_000.0);
        for (item, weight) in [(-1, 100_000.0), (-2, 110_000.0), (-3, 120_000.0)] {
            let retained = sketch.iter().find(|&(&sample, _)| sample == item);
            assert_eq!(retained, Some((&item, weight)));
        }
        let light = sketch.estimate_subset_sum(|&item| item >= 0);
        assert_eq!(light.estimate, 2000.0);

        assert_eq!(sketch.serialize(), bytes, "{language}");
    }
}

#[test]
fn a_sample_with_a_finite_total_can_be_restored_near_the_weight_limit() {
    let heavy = 3.0 * 2.0_f64.powi(1022);
    let light = 2.0_f64.powi(1021);
    // The three weights sum to f64::MAX after rounding.
    // Adding the light weights first rounds their sum up, so adding the heavy weight overflows.
    let other_light = f64::from_bits(light.to_bits() - 5);
    let mut sketch = VarOptSketch::new(2).unwrap();
    for (item, weight) in [(0_u8, heavy), (1, light), (2, other_light)] {
        sketch.update_with_weight(item, weight).unwrap();
    }

    let restored = VarOptSketch::<u8>::deserialize(&sketch.serialize()).unwrap();
    assert_eq!(sketch.total_weight(), f64::MAX);
    assert_eq!(restored.total_weight(), f64::MAX);
}

#[test]
fn unit_weights_survive_sampling_and_restoration_near_the_weight_limit() {
    let mut sketch = VarOptSketch::new(9).unwrap();
    sketch.update_with_weight(0_u8, f64::MAX).unwrap();
    // The seven intermediate weights together approach half an ULP at f64::MAX.
    let weight = 2.0_f64.powi(970) / 7.0;
    for item in 1..=7 {
        sketch.update_with_weight(item, weight).unwrap();
    }
    sketch.update(8);
    sketch.update(9);

    let restored = VarOptSketch::<u8>::deserialize(&sketch.serialize()).unwrap();
    for sample in [sketch, restored] {
        assert_eq!(sample.estimate_subset_sum(|&item| item >= 8).estimate, 2.0);
    }
}

#[test]
fn empty_and_exact_unions_match_cpp_wire_images() {
    // Produced by DataSketches C++ at revision 16d4ea6f2013f7fb005eb53ea2b88bf5da937652.
    let empty = [0x01, 0x02, 0x0e, 0x04, 0x80, 0, 0, 0];
    let exact = [
        0x04, 0x02, 0x0e, 0, 0x80, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0xc3, 0x02, 0x0d, 0x80, 0x80, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0,
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x20, 0x40, 0, 0, 0, 0, 0, 0, 0, 0x45, 0x40,
    ];

    assert_eq!(snapshot("rust", "union_double_empty"), empty);
    let union = VarOptUnion::<f64>::deserialize(&empty).unwrap();
    assert!(union.is_empty());
    assert_eq!(union.max_k(), 128);
    assert_eq!(union.serialize(), empty);

    assert_eq!(snapshot("rust", "union_double_exact"), exact);
    let union = VarOptUnion::<f64>::deserialize(&exact).unwrap();
    assert_eq!(union.max_k(), 128);
    assert_eq!(union.num_inputs_seen(), 1);
    let sketch = union.to_sketch();
    assert!(!sketch.is_estimation_mode());
    assert_eq!(sketch.iter().collect::<Vec<_>>(), [(&42.0, 8.0)]);
    assert_eq!(union.serialize(), exact);
}

#[test]
fn serialized_marked_weights_sum_to_the_outer_tau_numerator_within_cpp_tolerance() {
    let mut sketch = VarOptSketch::new(12).unwrap();
    for item in 0_u32..13 {
        sketch.update_with_weight(item, 1_000_000.0).unwrap();
    }
    let mut union = VarOptUnion::new(12).unwrap();
    union.merge(&sketch);

    // DataSketches C++ sums the marked weights in wire order. All 12 samples are marked.
    let bytes = union.serialize();
    let numerator = f64::from_le_bytes(bytes[16..24].try_into().unwrap());
    let mut sum = 0.0;
    for weight in bytes[56..56 + 12 * 8].chunks_exact(8) {
        sum += f64::from_le_bytes(weight.try_into().unwrap());
    }
    assert!((sum - numerator).abs() <= 1e-10);

    let restored = VarOptUnion::<u32>::deserialize(&bytes).unwrap();
    assert_eq!(restored.to_sketch().total_weight(), 13_000_000.0);
}

#[test]
fn merging_an_equal_threshold_sample_keeps_all_samples_before_and_after_restoration() {
    for (k, weight) in [(1, 1e7 / 6.0), (3, 0.43)] {
        let mut sampled = VarOptSketch::new(k).unwrap();
        for item in 0..=k {
            sampled.update_with_weight(item, weight).unwrap();
        }
        let mut union = VarOptUnion::new(8 * k).unwrap();
        for _ in 0..7 {
            union.merge(&sampled);
        }

        let restored = VarOptUnion::<u32>::deserialize(&union.serialize()).unwrap();
        for mut union in [union, restored] {
            union.merge(&sampled);
            assert_eq!(union.to_sketch().num_retained(), 8 * k as usize);
        }
    }
}

#[test]
fn unions_with_a_rounding_adjustment_on_the_last_sample_keep_all_equal_threshold_samples() {
    let mut sampled = VarOptSketch::new(31).unwrap();
    for item in 0_u32..96 {
        sampled.update(item);
    }
    let mut union = VarOptUnion::new(93).unwrap();
    union.merge(&sampled);

    // DataSketches C++ and Java assign the remaining weight to the last marked sample.
    let mut bytes = union.serialize();
    bytes[16..24].copy_from_slice(&96.0_f64.to_le_bytes());
    let mut sum = 0.0;
    for (i, slot) in bytes[56..56 + 31 * 8].chunks_exact_mut(8).enumerate() {
        let weight = if i == 30 { 96.0 - sum } else { 96.0_f64 / 31.0 };
        slot.copy_from_slice(&weight.to_le_bytes());
        sum += weight;
    }

    let mut union = VarOptUnion::<u32>::deserialize(&bytes).unwrap();
    union.merge(&sampled);
    assert_eq!(union.to_sketch().num_retained(), 62);

    let mut union = VarOptUnion::<u32>::deserialize(&union.serialize()).unwrap();
    union.merge(&sampled);
    let result = union.to_sketch();
    assert_eq!(result.num_retained(), 93);
    assert_eq!(result.total_weight(), 288.0);
}

#[test]
fn restored_sampling_unions_can_merge_and_increase_result_capacity() {
    let mut extra = VarOptSketch::new(16).unwrap();
    for item in 1000..1016 {
        extra.update_with_weight(f64::from(item), 2.0).unwrap();
    }

    for language in LANGUAGES {
        let bytes = snapshot(language, "union_double_sampling");
        let mut union = VarOptUnion::<f64>::deserialize(&bytes)
            .unwrap_or_else(|error| panic!("{language}: {error}"));
        assert_eq!(union.max_k(), 128);
        assert_eq!(union.num_inputs_seen(), 97);
        assert_eq!(union.num_retained(), 32);
        assert_eq!(union.serialize(), bytes, "{language}");

        let before = union.to_sketch();
        assert_eq!(before.num_inputs_seen(), 97);
        assert!((before.total_weight() - 1120.0).abs() < 1e-10);
        let light = before.estimate_subset_sum(|&item| item >= 0.0);
        assert!((light.estimate - 96.0).abs() < 1e-10);

        union.merge(&extra);
        let after = union.to_sketch();
        assert_eq!(after.num_inputs_seen(), 113);
        assert!((after.total_weight() - 1152.0).abs() < 1e-10);
        assert!(after.num_retained() > before.num_retained(), "{language}");
        let light = after.estimate_subset_sum(|&item| item >= 0.0);
        assert!((light.estimate - 128.0).abs() < 1e-10);
    }
}

#[test]
fn strict_decoding_rejects_trailing_bytes_and_frame_decoding_leaves_them_unread() {
    let sketch_bytes = snapshot("java", "sketch_string_exact");
    let union_bytes = snapshot("java", "union_double_sampling");
    let frames = [sketch_bytes.as_slice(), &union_bytes, &sketch_bytes].concat();

    let error = VarOptSketch::<String>::deserialize(&frames).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    let (sketch, remaining) = VarOptSketch::<String>::deserialize_frame(&frames).unwrap();
    assert_eq!(sketch.num_inputs_seen(), 200);
    assert_eq!(remaining, &frames[sketch_bytes.len()..]);

    let error = VarOptUnion::<f64>::deserialize(remaining).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    let (union, remaining) = VarOptUnion::<f64>::deserialize_frame(remaining).unwrap();
    assert_eq!(union.num_inputs_seen(), 97);
    assert_eq!(remaining, sketch_bytes);
}

#[test]
fn the_union_and_its_result_round_trip_after_downsampling_near_the_weight_limit() {
    // The exact sum is one eighth of an ULP below f64::MAX.
    let light = f64::from_bits(0x7f8a_8129_b67f_b29c);
    let heavy = f64::from_bits(0x7fe8_8bac_44ac_15c3);
    let mut exact = VarOptSketch::new(19).unwrap();
    for item in 1..=18 {
        exact.update_with_weight(item, light).unwrap();
    }
    exact.update_with_weight(0, heavy).unwrap();
    let mut union = VarOptUnion::new(2).unwrap();
    union.merge(&exact);

    let restored = VarOptUnion::<u32>::deserialize(&union.serialize()).unwrap();
    assert_eq!(restored.num_inputs_seen(), 19);
    assert_eq!(restored.num_retained(), 2);
    for result in [union.to_sketch(), restored.to_sketch()] {
        let sketch = VarOptSketch::<u32>::deserialize(&result.serialize()).unwrap();
        assert_eq!(sketch.num_inputs_seen(), 19);
        assert_eq!(sketch.num_retained(), 2);
        let retained = sketch.iter().find(|&(&item, _)| item == 0);
        assert_eq!(retained, Some((&0, heavy)));
        let sampled_weight = sketch.estimate_subset_sum(|&item| item != 0).estimate;
        assert!((f64::MAX.next_down()..=f64::MAX).contains(&(heavy + sampled_weight)));
    }
}

#[test]
fn a_union_of_a_maximum_weight_item_and_a_sample_can_be_restored() {
    let mut exact = VarOptSketch::new(1).unwrap();
    exact.update_with_weight(0_u32, f64::MAX).unwrap();
    let mut sampled = VarOptSketch::new(11).unwrap();
    let weight = 2.0_f64.powi(970).next_down() / 16.0;
    for item in 1..=16 {
        sampled.update_with_weight(item, weight).unwrap();
    }
    let mut union = VarOptUnion::new(12).unwrap();
    union.merge(&exact);
    union.merge(&sampled);

    let restored = VarOptUnion::<u32>::deserialize(&union.serialize()).unwrap();
    assert_eq!(restored.num_inputs_seen(), 17);
    assert_eq!(restored.num_retained(), 12);
}

#[test]
fn a_restored_union_produces_a_restorable_sketch_at_the_weight_limit() {
    let mut union = VarOptUnion::new(16).unwrap();
    let light = f64::from_bits(0x7f91_1111_1111_1126);
    // All sampled partitions share a threshold of twice the light weight.
    // Summing their reservoir weights in order overshoots the total by more than one ULP.
    // Even the next smaller float overflows when added to the heavy item.
    for k in [1, 2, 2, 1, 1, 2, 2, 2, 2] {
        let mut sampled = VarOptSketch::new(k).unwrap();
        for _ in 0..2 * k {
            sampled.update_with_weight(k, light).unwrap();
        }
        union.merge(&sampled);
    }

    let heavy = f64::from_bits(0x7fdf_ffff_ffff_ffd7);
    let mut exact = VarOptSketch::new(1).unwrap();
    exact.update_with_weight(0, heavy).unwrap();
    union.merge(&exact);

    let union = VarOptUnion::<u32>::deserialize(&union.serialize()).unwrap();
    let result = union.to_sketch();
    let restored = VarOptSketch::<u32>::deserialize(&result.serialize()).unwrap();
    assert_eq!(restored.num_inputs_seen(), 31);
    assert_eq!(restored.num_retained(), 16);
    let sampled_weight = restored.estimate_subset_sum(|&item| item != 0).estimate;
    assert_eq!(heavy + sampled_weight, f64::MAX.next_down());
    assert_eq!(restored.total_weight(), heavy + sampled_weight);
}

#[test]
fn sketch_images_with_invalid_counts_weights_or_item_payloads_are_rejected() {
    let sampling = snapshot("java", "sketch_long_sampling");
    for (reason, offset, value) in [
        ("input count equals k", 8, 1024_u64.to_le_bytes()),
        ("non-finite heavy weight", 32, f64::NAN.to_le_bytes()),
        ("heavy weight below threshold", 32, 0.1_f64.to_le_bytes()),
    ] {
        let mut invalid = sampling.clone();
        invalid[offset..offset + value.len()].copy_from_slice(&value);
        let error = VarOptSketch::<i64>::deserialize(&invalid).expect_err(reason);
        assert_eq!(error.kind(), ErrorKind::InvalidData, "{reason}");
    }

    let error = VarOptSketch::<i64>::deserialize(&sampling[..36]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);

    let exact = snapshot("java", "sketch_string_exact");
    let error = VarOptSketch::<String>::deserialize(&exact[..exact.len() - 1]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

#[test]
fn union_images_with_invalid_gadget_state_are_rejected() {
    // The exact gadget has 32 weights following the union and sketch preambles.
    const MARKS_OFFSET: usize = 32 + 24 + 32 * size_of::<f64>();
    let sampling = snapshot("java", "union_double_sampling");
    for (reason, offset, value) in [
        ("wrong gadget family", 34, &[14][..]),
        ("gadget capacity mismatch", 36, &127_u32.to_le_bytes()),
        ("input count below gadget count", 8, &31_u64.to_le_bytes()),
        ("excess outer weight", 16, &2000.0_f64.to_le_bytes()),
        ("missing gadget marks", MARKS_OFFSET, &[0; 4]),
    ] {
        let mut invalid = sampling.clone();
        invalid[offset..offset + value.len()].copy_from_slice(value);
        let error = VarOptUnion::<f64>::deserialize(&invalid).expect_err(reason);
        assert_eq!(error.kind(), ErrorKind::InvalidData, "{reason}");
    }

    let error = VarOptUnion::<f64>::deserialize(&sampling[..MARKS_OFFSET]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

#[test]
fn marked_weights_can_differ_only_as_needed_to_round_the_shared_threshold() {
    let unit = f64::from_bits(1);
    for (weight, count) in [(1.0, 3), (unit, 4), (unit, 3)] {
        let mut sketch = VarOptSketch::new(2).unwrap();
        for item in 0_u32..count {
            sketch.update_with_weight(item, weight).unwrap();
        }
        let mut union = VarOptUnion::new(3).unwrap();
        union.merge(&sketch);

        // Preserve the total. Only three subnormal units require unequal weights.
        let mut bytes = union.serialize();
        bytes[56..64].copy_from_slice(&weight.to_le_bytes());
        bytes[64..72].copy_from_slice(&(f64::from(count - 1) * weight).to_le_bytes());
        let restored = VarOptUnion::<u32>::deserialize(&bytes);
        if weight == unit && count == 3 {
            assert_eq!(restored.unwrap().to_sketch().total_weight(), 3.0 * unit);
        } else {
            assert_eq!(restored.unwrap_err().kind(), ErrorKind::InvalidData);
        }
    }
}
