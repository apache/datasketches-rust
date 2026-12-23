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

use super::sketch::QuantilesSketch;
use super::sorted_view::SortedView;
use super::sorted_view::pmf_from_cdf;
use super::sorted_view::rank;
use super::sorted_view::validate_rank;
use super::sorted_view::validate_split_points;
use crate::common::SearchCriteria;
use crate::error::Error;

impl<T: Clone + Ord> QuantilesSketch<T> {
    /// Returns an owned, sorted snapshot of the current sketch.
    ///
    /// Reuse this snapshot for repeated quantile, CDF, or PMF queries to avoid rebuilding the view.
    pub fn sorted_view(&self) -> SortedView<T> {
        SortedView::new(&self.levels, self.min_item().zip(self.max_item()))
    }

    /// Returns the maximum difference between the two estimated cumulative distributions.
    ///
    /// The Kolmogorov–Smirnov statistic is between `0.0` and `1.0`. Returns `None` if either
    /// sketch is empty. Compares the sorted weighted views in a single merge pass.
    pub fn ks_delta(&self, other: &Self) -> Option<f64> {
        if self.is_empty() || other.is_empty() {
            return None;
        }
        let left = self.sorted_view();
        let right = other.sorted_view();
        crate::common::kolmogorov_smirnov::delta(
            left.cumulative_weights(),
            right.cumulative_weights(),
            left.total_weight(),
            right.total_weight(),
        )
    }

    /// Returns the approximate Kolmogorov–Smirnov rejection threshold.
    ///
    /// The threshold uses the retained sample counts and both normalized rank errors.
    /// Returns `Ok(None)` if either sketch is empty.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` unless `p_value` is strictly between `0.0` and `1.0`,
    /// even when either sketch is empty.
    pub fn ks_threshold(&self, other: &Self, p_value: f64) -> Result<Option<f64>, Error> {
        crate::common::kolmogorov_smirnov::threshold(
            self.num_retained(),
            other.num_retained(),
            self.normalized_rank_error(),
            other.normalized_rank_error(),
            p_value,
        )
    }

    /// Returns whether the approximate Kolmogorov–Smirnov test rejects equal distributions.
    ///
    /// Returns `Ok(false)` if either sketch is empty or the statistic does not exceed the
    /// approximate threshold. Failure to reject does not establish equality.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` unless `p_value` is strictly between `0.0` and `1.0`.
    pub fn ks_test(&self, other: &Self, p_value: f64) -> Result<bool, Error> {
        let Some(threshold) = self.ks_threshold(other, p_value)? else {
            return Ok(false);
        };
        Ok(threshold < 1.0 && self.ks_delta(other).is_some_and(|delta| delta > threshold))
    }

    /// Estimates the fraction of items below `item` (`Exclusive`) or at or below it (`Inclusive`).
    /// Returns `None` if the sketch is empty.
    pub fn rank(&self, item: &T, criteria: SearchCriteria) -> Option<f64> {
        rank(
            &self.levels,
            self.min_item().zip(self.max_item()),
            self.total_weight(),
            item,
            criteria,
        )
    }

    /// Returns an observed item as the estimated quantile at `rank`.
    /// Returns `Ok(None)` if the sketch is empty.
    ///
    /// For interior ranks, the target weight is `rank * total_weight`, computed in `f64`.
    /// Above `2^53`, rounding the total weight can change which item is selected.
    /// `Inclusive` selects the first item whose cumulative weight is at least the target.
    /// `Exclusive` selects the first item whose cumulative weight exceeds it.
    /// Both criteria return the recorded minimum at rank `0.0` and maximum at rank `1.0`.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if `rank` is NaN or outside `[0.0, 1.0]`, even for an empty
    /// sketch.
    pub fn quantile(&self, rank: f64, criteria: SearchCriteria) -> Result<Option<T>, Error> {
        validate_rank(rank)?;
        if self.is_empty() {
            return Ok(None);
        }
        if rank == 0.0 {
            return Ok(self.min_item().cloned());
        }
        if rank == 1.0 {
            return Ok(self.max_item().cloned());
        }
        Ok(self.sorted_view().quantile_at_valid_rank(rank, criteria))
    }

    /// Returns quantiles in the order requested, or `Ok(None)` if the sketch is empty.
    ///
    /// Each result follows the same endpoint and search rules as [`quantile`](Self::quantile).
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if any rank is NaN or outside `[0.0, 1.0]`, even for an empty
    /// sketch.
    pub fn quantiles(
        &self,
        ranks: &[f64],
        criteria: SearchCriteria,
    ) -> Result<Option<Vec<T>>, Error> {
        ranks.iter().copied().try_for_each(validate_rank)?;
        if self.is_empty() {
            return Ok(None);
        }
        if ranks.is_empty() {
            return Ok(Some(Vec::new()));
        }
        Ok(Some(
            self.sorted_view().quantiles_at_valid_ranks(ranks, criteria),
        ))
    }

    /// Returns the normalized rank of each split point, followed by `1.0`.
    ///
    /// Returns `Ok(None)` if the sketch is empty.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if the split points are not strictly increasing.
    pub fn cdf(
        &self,
        split_points: &[T],
        criteria: SearchCriteria,
    ) -> Result<Option<Vec<f64>>, Error> {
        validate_split_points(split_points)?;
        if self.is_empty() {
            return Ok(None);
        }
        if split_points.is_empty() {
            return Ok(Some(vec![1.0]));
        }
        Ok(Some(
            self.sorted_view()
                .cdf_at_valid_split_points(split_points, criteria),
        ))
    }

    /// Returns the fraction of stream weight in each of the `split_points.len() + 1` bins.
    ///
    /// At a split point, `Inclusive` counts ties in the lower bin and `Exclusive` in the upper bin.
    /// A nonempty bin can have probability `0.0` if its cumulative ranks round to the same `f64`.
    /// Returns `Ok(None)` if the sketch is empty.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if the split points are not strictly increasing.
    pub fn pmf(
        &self,
        split_points: &[T],
        criteria: SearchCriteria,
    ) -> Result<Option<Vec<f64>>, Error> {
        Ok(self.cdf(split_points, criteria)?.map(pmf_from_cdf))
    }
}
