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

use datasketches::common::NonNanFloat;
use datasketches::common::SearchCriteria::Exclusive;
use datasketches::common::SearchCriteria::Inclusive;
use datasketches::error::ErrorKind;
use datasketches::quantiles::QuantilesSketch;

#[test]
fn valid_queries_on_an_empty_sketch_have_no_result() {
    let sketch = QuantilesSketch::<i32>::default();
    assert_eq!(sketch.rank(&1, Inclusive), None);
    assert_eq!(sketch.quantile(0.5, Inclusive).unwrap(), None);
    assert_eq!(sketch.quantiles(&[0.0, 1.0], Inclusive).unwrap(), None);
    assert_eq!(sketch.cdf(&[1, 2], Inclusive).unwrap(), None);
    assert_eq!(sketch.pmf(&[1, 2], Inclusive).unwrap(), None);
}

#[test]
fn queries_validate_arguments_and_handle_empty_batches_regardless_of_sketch_state() {
    for n in [0, 1] {
        let mut sketch = QuantilesSketch::default();
        for item in 0..n {
            sketch.update(item);
        }

        for rank in [-0.1, 1.1, f64::NAN] {
            assert_eq!(
                sketch.quantile(rank, Inclusive).unwrap_err().kind(),
                ErrorKind::InvalidArgument
            );
            assert_eq!(
                sketch
                    .quantiles(&[0.5, rank], Inclusive)
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidArgument
            );
        }
        for split_points in [[1, 1], [2, 1]] {
            assert_eq!(
                sketch.cdf(&split_points, Inclusive).unwrap_err().kind(),
                ErrorKind::InvalidArgument
            );
            assert_eq!(
                sketch.pmf(&split_points, Inclusive).unwrap_err().kind(),
                ErrorKind::InvalidArgument
            );
        }

        let quantiles = (n != 0).then(Vec::new);
        let distribution = (n != 0).then(|| vec![1.0]);
        assert_eq!(sketch.quantiles(&[], Inclusive).unwrap(), quantiles);
        assert_eq!(sketch.cdf(&[], Inclusive).unwrap(), distribution);
        assert_eq!(sketch.pmf(&[], Inclusive).unwrap(), distribution);
    }
}

#[test]
fn the_median_reflects_updates_and_merges() {
    let mut sketch = QuantilesSketch::default();
    sketch.update(3);
    assert_eq!(sketch.quantile(0.5, Inclusive).unwrap(), Some(3));

    sketch.update(1);
    assert_eq!(sketch.quantile(0.5, Inclusive).unwrap(), Some(1));

    let mut other = QuantilesSketch::default();
    other.update(2);
    sketch.merge(&other);
    assert_eq!(sketch.quantile(0.5, Inclusive).unwrap(), Some(2));
}

#[test]
fn a_sorted_view_retains_its_snapshot_after_updates() {
    let mut sketch = QuantilesSketch::default();
    sketch.update(1);
    sketch.update(2);
    let snapshot = sketch.sorted_view();

    sketch.update(3);
    let current = sketch.sorted_view();
    assert_eq!(snapshot.total_weight(), 2);
    assert_eq!(snapshot.quantile(0.5, Inclusive).unwrap(), Some(1));
    assert_eq!(current.total_weight(), 3);
    assert_eq!(current.quantile(0.5, Inclusive).unwrap(), Some(2));
}

#[test]
fn exact_queries_respect_search_criteria_at_repeated_items() {
    let mut sketch = QuantilesSketch::default();
    for item in [3, 1, 2, 1] {
        sketch.update(item);
    }

    assert_eq!(sketch.rank(&1, Inclusive), Some(0.5));
    assert_eq!(sketch.rank(&1, Exclusive), Some(0.0));
    assert_eq!(sketch.quantile(0.5, Inclusive).unwrap(), Some(1));
    assert_eq!(sketch.quantile(0.5, Exclusive).unwrap(), Some(2));
    assert_eq!(
        sketch.cdf(&[1, 2], Inclusive).unwrap(),
        Some(vec![0.5, 0.75, 1.0])
    );
    assert_eq!(
        sketch.pmf(&[1, 2], Exclusive).unwrap(),
        Some(vec![0.0, 0.5, 0.5])
    );
}

#[test]
fn estimation_mode_rank_cdf_and_pmf_account_for_item_weights_and_ties() {
    let mut sketch = QuantilesSketch::new(2).unwrap();
    for item in [1, 1, 2, 2, 1] {
        sketch.update(item);
    }
    assert!(sketch.is_estimation_mode());

    // Either compaction offset preserves one copy of each value with weight two.
    let split_points = [1, 2];
    for (criteria, cdf, pmf) in [
        (Inclusive, [0.6, 1.0, 1.0], [0.6, 0.4, 0.0]),
        (Exclusive, [0.0, 0.6, 1.0], [0.0, 0.6, 0.4]),
    ] {
        for (item, rank) in split_points.iter().zip(cdf) {
            assert_eq!(sketch.rank(item, criteria), Some(rank));
        }
        assert_eq!(sketch.cdf(&split_points, criteria).unwrap().unwrap(), cdf);
        assert_eq!(sketch.pmf(&split_points, criteria).unwrap().unwrap(), pmf);
    }
}

#[test]
fn quantile_endpoints_return_the_recorded_extrema() {
    let mut sketch = QuantilesSketch::new(2).unwrap();
    for item in [0.0, -0.0, -0.0, -0.0, -0.0] {
        sketch.update(NonNanFloat::<f64>::new(item).unwrap());
    }

    // Signed zeros compare equal. The recorded minimum and maximum both keep the initial +0.0.
    let expected = 0.0f64.to_bits();
    let ranks = [0.0, 1.0];
    let view = sketch.sorted_view();
    for criteria in [Inclusive, Exclusive] {
        for rank in ranks {
            let item = sketch.quantile(rank, criteria).unwrap().unwrap();
            assert_eq!(item.to_bits(), expected);
            let item = view.quantile(rank, criteria).unwrap().unwrap();
            assert_eq!(item.to_bits(), expected);
        }

        for items in [
            sketch.quantiles(&ranks, criteria).unwrap().unwrap(),
            view.quantiles(&ranks, criteria).unwrap().unwrap(),
        ] {
            let bits: Vec<_> = items.iter().map(|item| item.to_bits()).collect();
            assert_eq!(bits, [expected, expected]);
        }
    }
}

#[test]
fn inclusive_quantile_uses_the_unrounded_rank_product() {
    let mut sketch = QuantilesSketch::default();
    for item in 1..=100 {
        sketch.update(item);
    }

    // In f64, 0.14 * 100 is slightly greater than 14.
    assert_eq!(sketch.quantile(0.14, Inclusive).unwrap(), Some(15));
}

#[test]
fn a_discarded_extremum_still_contributes_weight_to_queries() {
    let mut sketch = QuantilesSketch::new(2).unwrap();
    for item in 1..=4 {
        sketch.update(item);
    }

    let view = sketch.sorted_view();
    assert_eq!(view.len(), sketch.num_retained() + 1);
    assert_eq!(view.total_weight(), 4);
    assert_eq!(
        view.quantiles(&[0.875, 0.25], Inclusive).unwrap(),
        Some(vec![4, 1])
    );
    assert_eq!(sketch.quantile(0.25, Inclusive).unwrap(), Some(1));
    assert_eq!(sketch.quantile(0.75, Exclusive).unwrap(), Some(4));

    // The discarded endpoint receives one unit. The retained endpoint still has weight two.
    if sketch.iter().any(|(&item, _)| item == 1) {
        assert_eq!(sketch.rank(&4, Exclusive), Some(0.75));
    } else {
        assert_eq!(sketch.rank(&1, Inclusive), Some(0.25));
    }
}

#[test]
fn kolmogorov_smirnov_matches_exact_cdfs_with_ties() {
    let left_items = [-2, 0, 0, 2, 3];
    let right_items = [0, 1, 1, 1, 7, 8];
    let mut left = QuantilesSketch::default();
    let mut right = QuantilesSketch::default();
    for value in left_items {
        left.update(value);
    }
    for value in right_items {
        right.update(value);
    }

    // Evaluate the empirical CDFs independently at every point in the combined support.
    let expected = left_items
        .into_iter()
        .chain(right_items)
        .map(|x| {
            let l = left_items.iter().filter(|&&v| v <= x).count() as f64 / left_items.len() as f64;
            let r =
                right_items.iter().filter(|&&v| v <= x).count() as f64 / right_items.len() as f64;
            (l - r).abs()
        })
        .fold(0.0, f64::max);
    assert!((left.ks_delta(&right).unwrap() - expected).abs() <= f64::EPSILON);
    assert_eq!(left.ks_delta(&right), right.ks_delta(&left));
    assert_eq!(left.ks_delta(&left), Some(0.0));

    // Equal point masses should not appear different while duplicate counts are consumed.
    let mut tied_left = QuantilesSketch::default();
    let mut tied_right = QuantilesSketch::default();
    tied_left.update(5);
    tied_right.update(5);
    tied_right.update(5);
    assert_eq!(tied_left.ks_delta(&tied_right), Some(0.0));
}

#[test]
fn kolmogorov_smirnov_rejects_separated_streams_and_validates_empty_inputs() {
    let mut left = QuantilesSketch::default();
    let mut right = QuantilesSketch::default();
    for i in 0..1000 {
        left.update(i);
        right.update(i + 2000);
    }

    assert!(left.is_estimation_mode());
    assert!(right.is_estimation_mode());
    assert_eq!(left.ks_delta(&right), Some(1.0));
    let threshold = left.ks_threshold(&right, 0.05).unwrap().unwrap();
    assert!((0.0..1.0).contains(&threshold));
    assert!(left.ks_threshold(&right, 0.01).unwrap().unwrap() > threshold);
    assert!(left.ks_test(&right, 0.05).unwrap());
    assert!(!left.ks_test(&left, 0.05).unwrap());

    let empty = QuantilesSketch::default();
    assert_eq!(left.ks_delta(&empty), None);
    assert_eq!(empty.ks_threshold(&right, 0.05).unwrap(), None);
    assert!(!empty.ks_test(&right, 0.05).unwrap());
    for invalid in [0.0, 1.0, -0.2, 1.1, f64::NAN, f64::INFINITY] {
        assert_eq!(
            empty.ks_test(&right, invalid).unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
    }
}
