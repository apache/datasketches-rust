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

use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;

use datasketches::varopt::VarOptSketch;
use datasketches::varopt::VarOptUnion;

use super::make_sketch;
use super::samples_by_item;

#[test]
fn exact_inputs_keep_original_weights_when_they_fit() {
    let mut union = VarOptUnion::new(4).unwrap();
    union.merge(&make_sketch(1, [(0, 2.0)]));
    union.merge(&make_sketch(4, [(1, 4.0), (2, 1.0)]));
    union.merge(&make_sketch(2, []));

    assert_eq!(union.num_inputs_seen(), 3);
    let result = union.to_sketch();
    assert!(!result.is_estimation_mode());
    assert_eq!(result.k(), 4);
    assert_eq!(result.num_inputs_seen(), 3);
    assert_eq!(result.total_weight(), 7.0);
    assert_eq!(samples_by_item(&result), [(0, 2.0), (1, 4.0), (2, 1.0)]);
}

#[test]
fn reset_clears_samples_and_keeps_the_configured_capacity() {
    let mut union = VarOptUnion::new(8).unwrap();
    union.merge(&make_sketch(2, (0..8).map(|item| (item, 1.0))));
    union.reset();

    assert_eq!(union.max_k(), 8);
    assert_eq!(union.num_inputs_seen(), 0);
    let result = union.to_sketch();
    assert_eq!(result.k(), 8);
    assert_eq!(result.num_retained(), 0);
    assert_eq!(result.total_weight(), 0.0);

    // The new input has a lower sampling threshold and should keep both samples after reset.
    let fresh = make_sketch(2, (0..6).map(|item| (item, 1.0)));
    union.merge(&fresh);
    let result = union.to_sketch();
    assert_eq!(result.k(), 2);
    assert_eq!(result.num_inputs_seen(), 6);
    assert_eq!(samples_by_item(&result), samples_by_item(&fresh));
}

#[test]
fn equal_threshold_inputs_keep_all_samples_when_they_fit() {
    let first = make_sketch(3, [(0, 8.0), (1, 1.0), (2, 1.0), (3, 1.0), (4, 1.0)]);
    let second = make_sketch(4, (5..13).map(|item| (item, 1.0)));
    let exact = make_sketch(1, [(13, 16.0)]);
    let mut union = VarOptUnion::new(10).unwrap();
    union.merge(&first);
    union.merge(&second);
    union.merge(&exact);

    let result = union.to_sketch();
    assert!(result.is_estimation_mode());
    assert_eq!(result.k(), 8);
    assert_eq!(result.num_inputs_seen(), 14);
    assert_eq!(result.total_weight(), 36.0);
    let mut expected = samples_by_item(&first);
    expected.extend(samples_by_item(&second));
    expected.push((13, 16.0));
    assert_eq!(samples_by_item(&result), expected);

    let subset = result.estimate_subset_sum(|&item| item > 0 && item < 13);
    assert_eq!(subset.estimate, 12.0);
    assert!(subset.lower_bound < subset.estimate);
}

#[test]
fn unequal_threshold_inputs_share_a_common_sampling_weight() {
    let first = make_sketch(2, (0..10).map(|item| (item, 1.0)));
    let second = make_sketch(3, (10..19).map(|item| (item, 1.0)));

    // With four slots, the weight-3 samples would fill two slots at an adjusted weight of 4.5.
    // That would make the two weight-5 samples appear exact.
    // Three slots bring every sample under the common threshold.
    for (max_k, expected_k) in [(8, 3), (2, 2)] {
        let mut union = VarOptUnion::new(max_k).unwrap();
        union.merge(&first);
        union.merge(&second);
        let result = union.to_sketch();

        assert!(result.is_estimation_mode());
        assert_eq!(result.k(), expected_k);
        assert_eq!(result.num_inputs_seen(), 19);
        assert_eq!(result.total_weight(), 19.0);

        let mut available: BTreeSet<_> = first
            .iter()
            .chain(second.iter())
            .map(|(&item, _)| item)
            .collect();
        let samples = result.iter();
        assert_eq!(samples.len(), expected_k as usize);
        for (item, weight) in samples {
            assert!(
                available.remove(item),
                "unexpected or duplicate item {item}"
            );
            assert_eq!(weight, 19.0 / f64::from(expected_k));
        }
    }
}

#[test]
fn below_threshold_exact_input_contributes_to_the_adjusted_sampling_weight() {
    let sampled = make_sketch(2, (0..8).map(|item| (item, 1.0)));
    let exact = make_sketch(1, [(8, 1.0)]);
    let mut union = VarOptUnion::new(8).unwrap();
    union.merge(&sampled);
    union.merge(&exact);

    let result = union.to_sketch();
    assert!(result.is_estimation_mode());
    assert_eq!(result.k(), 2);
    assert_eq!(result.num_inputs_seen(), 9);
    assert_eq!(result.total_weight(), 9.0);
    assert_eq!(
        result.iter().map(|(_, weight)| weight).collect::<Vec<_>>(),
        [4.5; 2]
    );
}

#[test]
fn rounded_subnormal_thresholds_still_require_resampling() {
    let weight = f64::from_bits(1);
    let four_at_capacity_three = make_sketch(3, (0..4).map(|item| (item, weight)));
    let exact = make_sketch(1, [(4, weight)]);
    let three_at_capacity_two = make_sketch(2, (0..3).map(|item| (item, weight)));
    let four_at_capacity_two = make_sketch(2, (3..7).map(|item| (item, weight)));

    for (first, second, num_inputs) in [
        // The exact item is lighter than the first threshold of 4/3 times its weight.
        (&four_at_capacity_three, &exact, 5),
        // Thresholds of 3/2 and 2 times the item weight both round to twice that weight.
        (&three_at_capacity_two, &four_at_capacity_two, 7),
    ] {
        let mut union = VarOptUnion::new(8).unwrap();
        union.merge(first);
        union.merge(second);
        let result = union.to_sketch();

        assert!(result.is_estimation_mode());
        assert!(
            result.k() < 4,
            "all four candidates retained for {num_inputs} inputs"
        );
        assert_eq!(result.total_weight(), f64::from(num_inputs) * weight);
    }
}

#[test]
fn one_slot_union_preserves_subnormal_reservoir_weight() {
    let weight = f64::from_bits(1);
    let source = make_sketch(4, (0..6).map(|item| (item, weight)));
    let mut union = VarOptUnion::new(1).unwrap();
    union.merge(&source);
    let result = union.to_sketch();

    assert_eq!(result.num_retained(), 1);
    let (_, adjusted_weight) = result.iter().next().unwrap();
    assert_eq!(adjusted_weight, 6.0 * weight);
}

#[test]
fn equal_subnormal_weights_keep_equal_inclusion_probabilities_after_merging() {
    const TRIALS: u32 = 8_192;
    let weight = f64::from_bits(1);
    let total_weight = 3.0 * weight;
    let mut retained = [0; 3];
    for seed in 0..TRIALS {
        let mut source = VarOptSketch::new(2)
            .unwrap()
            .with_random_seed(u64::from(seed));
        for item in 0..3 {
            source.update_with_weight(item, weight).unwrap();
        }
        let mut union = VarOptUnion::new(1)
            .unwrap()
            .with_random_seed(u64::from(seed + TRIALS));
        union.merge(&source);
        let result = union.to_sketch();

        let mut samples = result.iter();
        assert_eq!(samples.len(), 1);
        let (&item, adjusted_weight) = samples.next().unwrap();
        assert_eq!(adjusted_weight, total_weight);
        retained[item] += 1;
    }

    for (item, count) in retained.into_iter().enumerate() {
        let actual = f64::from(count) / f64::from(TRIALS);
        assert!(
            (actual - 1.0 / 3.0).abs() < 0.045,
            "item {item} was retained {count} times in {TRIALS} trials (expected one third)"
        );
    }
}

#[test]
fn weight_overflow_panics_before_changing_the_union() {
    let mut union = VarOptUnion::new(2).unwrap();
    union.merge(&make_sketch(1, [(0, f64::MAX)]));
    let source = make_sketch(1, [(1, f64::MAX)]);
    let overflow = catch_unwind(AssertUnwindSafe(|| union.merge(&source)));
    assert!(overflow.is_err());

    let result = union.to_sketch();
    assert_eq!(result.num_inputs_seen(), 1);
    assert_eq!(result.total_weight(), f64::MAX);
    assert_eq!(samples_by_item(&result), [(0, f64::MAX)]);
}
