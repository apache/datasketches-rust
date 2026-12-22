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

use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;

use datasketches::error::ErrorKind;
use datasketches::varopt::VarOptSketch;

use super::make_sketch;
use super::samples_by_item;

#[test]
fn subset_sums_are_exact_before_sampling() {
    let mut sketch = VarOptSketch::new(3).unwrap();
    let empty = sketch.estimate_subset_sum(|_| panic!("no items to test"));
    assert_eq!(
        [
            empty.estimate,
            empty.lower_bound,
            empty.upper_bound,
            empty.total_weight
        ],
        [0.0; 4]
    );

    // Two observations of the same item contribute their own weights.
    sketch.update_with_weight("a", 2.0).unwrap();
    sketch.update("b");
    sketch.update_with_weight("a", 3.0).unwrap();

    assert!(!sketch.is_estimation_mode());
    assert_eq!(sketch.num_inputs_seen(), 3);
    assert_eq!(sketch.num_retained(), 3);
    assert_eq!(sketch.total_weight(), 6.0);
    let mut samples: Vec<_> = sketch
        .iter()
        .map(|(&item, weight)| (item, weight))
        .collect();
    samples.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
    assert_eq!(samples, [("b", 1.0), ("a", 2.0), ("a", 3.0)]);

    let subset = sketch.estimate_subset_sum(|&item| item == "a");
    assert_eq!(
        [subset.estimate, subset.lower_bound, subset.upper_bound],
        [5.0; 3]
    );
    assert_eq!(subset.total_weight, 6.0);

    // Adding either unit on its own rounds back to the heavy weight.
    let heavy_weight = (1_u64 << 53) as f64;
    let sketch = make_sketch(3, [(0, heavy_weight), (1, 1.0), (2, 1.0)]);
    let expected = heavy_weight + 2.0;
    assert_eq!(sketch.total_weight(), expected);
    assert_eq!(sketch.estimate_subset_sum(|_| true).estimate, expected);
}

#[test]
fn sampled_subset_sums_use_adjusted_weights() {
    let sketch = make_sketch(3, [(0, 64.0), (1, 1.0), (2, 2.0), (3, 3.0), (4, 2.0)]);

    assert!(sketch.is_estimation_mode());
    assert_eq!(sketch.num_inputs_seen(), 5);
    assert_eq!(sketch.num_retained(), 3);
    let samples = samples_by_item(&sketch);
    assert_eq!(samples[0], (0, 64.0));
    let [(first, first_weight), (second, second_weight)] = samples[1..] else {
        panic!("expected two light samples");
    };
    assert!((1..=4).contains(&first) && (1..=4).contains(&second) && first < second);
    assert_eq!([first_weight, second_weight], [4.0; 2]);
    assert_eq!(sketch.total_weight(), 72.0);

    let subset = sketch.estimate_subset_sum(|&item| item == 0 || item == first);
    assert_eq!(subset.estimate, 68.0);
    assert_eq!(subset.total_weight, 72.0);
    assert!((64.0..subset.estimate).contains(&subset.lower_bound));
    assert!(subset.upper_bound > subset.estimate && subset.upper_bound <= 72.0);
    assert_eq!(sketch.estimate_subset_sum(|_| true).estimate, 72.0);
}

#[test]
fn light_items_are_sampled_in_proportion_to_weight() {
    const TRIALS: u32 = 8_192;
    let weights = [1.0, 2.0, 3.0, 2.0, 64.0];
    let mut retained = [0; 5];
    for seed in 0..TRIALS {
        let mut sketch = VarOptSketch::new(3)
            .unwrap()
            .with_random_seed(u64::from(seed));
        for (item, weight) in weights.into_iter().enumerate() {
            sketch.update_with_weight(item, weight).unwrap();
        }
        for (&item, _) in sketch.iter() {
            retained[item] += 1;
        }
    }

    // The four light items split two slots, so their common adjusted weight is 8 / 2.
    // Each light item's chance of inclusion is its original weight divided by 4.
    for (item, expected) in [0.25, 0.5, 0.75, 0.5].into_iter().enumerate() {
        let actual = f64::from(retained[item]) / f64::from(TRIALS);
        assert!(
            (actual - expected).abs() < 0.045,
            "item {item} was retained {} times in {TRIALS} trials (expected fraction {expected})",
            retained[item]
        );
    }
    assert_eq!(retained[4], TRIALS);
}

#[test]
fn one_slot_sample_represents_all_unit_weight_inputs() {
    let mut sketch = VarOptSketch::new(1).unwrap();
    for item in 0..16 {
        sketch.update(item);
    }

    assert!(sketch.is_estimation_mode());
    assert_eq!(sketch.num_inputs_seen(), 16);
    let mut samples = sketch.iter();
    assert_eq!(samples.len(), 1);
    let (&item, weight) = samples.next().unwrap();
    assert!((0..16).contains(&item));
    assert_eq!(weight, 16.0);
    assert_eq!(sketch.estimate_subset_sum(|_| true).estimate, 16.0);
}

#[test]
fn invalid_weights_leave_the_sample_unchanged() {
    let mut sketch = make_sketch(2, [(0, 2.0), (1, 8.0), (2, 2.0)]);
    let samples = samples_by_item(&sketch);
    for invalid in [0.0, -1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert_eq!(
            sketch.update_with_weight(3, invalid).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
        assert_eq!(sketch.num_inputs_seen(), 3);
        assert_eq!(sketch.total_weight(), 12.0);
        assert_eq!(samples_by_item(&sketch), samples);
    }
}

#[test]
fn weight_overflow_panics_before_changing_the_sample() {
    let mut sketch = make_sketch(2, [(0, f64::MAX)]);
    let overflow = catch_unwind(AssertUnwindSafe(|| sketch.update_with_weight(1, f64::MAX)));
    assert!(overflow.is_err());
    assert_eq!(sketch.num_inputs_seen(), 1);
    assert_eq!(sketch.total_weight(), f64::MAX);
    assert_eq!(samples_by_item(&sketch), [(0, f64::MAX)]);
}
