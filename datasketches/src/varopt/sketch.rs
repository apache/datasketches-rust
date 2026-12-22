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

use super::weight::remaining_weight;
use crate::common::ResizeFactor;
use crate::common::binomial_proportions::approximate_lower_bound_on_p;
use crate::common::binomial_proportions::approximate_upper_bound_on_p;
use crate::common::random::SplitMix64;
use crate::error::Error;

/// Largest sample size accepted by a VarOpt sketch or union.
pub const MAX_K: u32 = (1 << 31) - 2;

/// A compensated sum of weights that retains rounding errors separately.
#[derive(Clone, Copy, Default)]
pub(super) struct WeightSum {
    sum: f64,
    correction: f64,
}

impl WeightSum {
    pub(super) fn new(weight: f64) -> Self {
        Self {
            sum: weight,
            correction: 0.0,
        }
    }

    pub(super) fn add(&mut self, weight: f64) {
        // Neumaier summation keeps small weights that would vanish next to a heavy item.
        let larger = self.sum.max(weight);
        let smaller = self.sum.min(weight);
        // Retain a finite high word so the correction can still cancel rounded overflow.
        let next = (larger + smaller).min(f64::MAX);
        self.correction += (larger - next) + smaller;
        self.sum = next;
    }

    /// Returns the sum without the rounding correction for readers that add weights in sequence.
    pub(super) fn sequential_weight(&self) -> f64 {
        self.sum
    }

    pub(super) fn weight(&self) -> f64 {
        (self.sum + self.correction).min(f64::MAX)
    }

    pub(super) fn mean(&self, count: f64) -> f64 {
        // Rounding the total before division can shift the threshold by one ULP.
        // Recover the division residual against both parts of the sum.
        let mean = self.weight() / count;
        let residual = (-mean).mul_add(count, self.sum) + self.correction;
        mean + residual / count
    }
}

/// Result of estimating the total weight of items that match a predicate.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VarOptSubsetEstimate {
    /// Approximate lower bound on the matching weight.
    pub lower_bound: f64,
    /// Estimated matching weight.
    pub estimate: f64,
    /// Approximate upper bound on the matching weight.
    pub upper_bound: f64,
    /// Total weight of all input items.
    pub total_weight: f64,
}

#[derive(Debug, Clone)]
pub struct Sample<T> {
    pub item: T,
    pub weight: f64,
    pub marked: bool,
}

/// Returns the index to discard in `exact`, or `None` to discard a random reservoir item.
fn choose_exact_discard<T>(
    exact: &[Sample<T>],
    num_reservoir: usize,
    reservoir_weight: f64,
    candidate_weight: f64,
    mut draw: u64,
) -> Option<usize> {
    const DRAW_RANGE: f64 = (1_u128 << u64::BITS) as f64;
    let num_survivors = (exact.len() + num_reservoir - 1) as f64;
    let mut discard = |weight| {
        let inclusion_probability = (weight / candidate_weight) * num_survivors;
        if inclusion_probability >= 1.0 {
            return false;
        }

        // Draws at or above the inclusion threshold discard this item.
        // Subtracting modulo 2^64 shifts the other draws up by the discard interval's width.
        let threshold = (inclusion_probability * DRAW_RANGE) as u64;
        if draw >= threshold {
            return true;
        }
        draw = draw.wrapping_sub(threshold);
        false
    };

    // A heavy item's inclusion probability can round to one.
    // Test the lightest item first to preserve its chance of inclusion.
    // A lone reservoir item can be lighter than every exact candidate.
    let reservoir_first = num_reservoir == 1 && reservoir_weight < exact[exact.len() - 1].weight;
    if reservoir_first && discard(reservoir_weight) {
        return None;
    }
    for (index, sample) in exact.iter().enumerate().rev() {
        if discard(sample.weight) {
            return Some(index);
        }
    }

    // If no reservoir items remain eligible, assign any rounding residue to the heaviest item.
    (num_reservoir == 0 || reservoir_first).then_some(0)
}

/// Variance-optimal sample of a weighted stream.
///
/// The sketch retains up to `k` items.
/// Once sampling begins, heavy items keep their original weights.
/// Reservoir items share an adjusted weight.
/// These weights yield unbiased estimates of the total weight of any subset of the stream.
#[derive(Debug, Clone)]
pub struct VarOptSketch<T> {
    pub(super) rng: SplitMix64,
    pub(super) k: u32,
    pub(super) num_inputs_seen: u64,
    weight_upper_bound: f64,
    pub(super) reservoir_weight: f64,
    pub(super) num_heavy: usize,
    pub(super) num_marked_heavy: usize,
    /// Heavy items followed by reservoir items.
    /// The heavy items form a min-heap in estimation mode.
    /// Reservoir items share an adjusted weight.
    /// The sketch ignores their individual weights and marks.
    pub(super) samples: Vec<Sample<T>>,
    pub(super) resize_factor: ResizeFactor,
}

impl<T> VarOptSketch<T> {
    /// Creates an empty sketch with a maximum sample size of `k`.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidArgument`](crate::error::ErrorKind::InvalidArgument) if `k` is outside `1..=2_147_483_646`.
    pub fn new(k: u32) -> Result<Self, Error> {
        if !(1..=MAX_K).contains(&k) {
            return Err(Error::invalid_argument(format!(
                "k must be in 1..={MAX_K}, got {k}"
            )));
        }

        Ok(Self {
            rng: SplitMix64::from_thread_rng(),
            k,
            num_inputs_seen: 0,
            weight_upper_bound: 0.0,
            reservoir_weight: 0.0,
            num_heavy: 0,
            num_marked_heavy: 0,
            samples: Vec::new(),
            resize_factor: ResizeFactor::X8,
        })
    }

    /// Sets the seed for subsequent sampling decisions.
    ///
    /// By default, each sketch draws its seed from a thread-local stream.
    /// To reproduce a sample, use the same seed, capacity, and sequence of updates.
    /// This assumes the same crate version, toolchain, and platform.
    ///
    /// Cloning copies the generator state, and resetting the sketch keeps the stream going.
    /// Use distinct seeds for independent partitions.
    /// Avoid predictable seeds for adversarial inputs.
    /// Serialization omits the generator state.
    pub fn with_random_seed(mut self, seed: u64) -> Self {
        self.rng = SplitMix64::from_seed(seed);
        self
    }

    /// Returns the configured maximum sample size.
    pub fn k(&self) -> u32 {
        self.k
    }

    /// Returns the number of items observed in the stream.
    pub fn num_inputs_seen(&self) -> u64 {
        self.num_inputs_seen
    }

    /// Returns the number of retained items.
    pub fn num_retained(&self) -> usize {
        self.samples.len()
    }

    fn heavy_weights(&self) -> impl Iterator<Item = f64> + '_ {
        self.samples[..self.num_heavy]
            .iter()
            .map(|sample| sample.weight)
    }

    fn represented_weights(&self) -> impl Iterator<Item = f64> + '_ {
        self.heavy_weights()
            .chain(std::iter::once(self.reservoir_weight))
    }

    pub(super) fn refresh_weight_upper_bound(&mut self) {
        self.weight_upper_bound = self
            .heavy_weights()
            .fold(self.reservoir_weight, |bound, weight| {
                (bound + weight).next_up()
            });
    }

    pub(super) fn total_weight_overflows(&self) -> bool {
        !self.weight_upper_bound.is_finite()
            && remaining_weight(self.represented_weights()).is_none()
    }

    /// Returns the total stream weight.
    pub fn total_weight(&self) -> f64 {
        let mut sum = WeightSum::default();
        for weight in self.represented_weights() {
            sum.add(weight);
        }
        sum.weight()
    }

    /// Returns `true` if the sketch has observed no items.
    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }

    /// Returns `true` if the sketch has begun sampling.
    pub fn is_estimation_mode(&self) -> bool {
        self.samples.len() > self.num_heavy
    }

    /// Resets the sketch to its empty state while retaining `k`.
    pub fn reset(&mut self) {
        self.samples.clear();
        self.num_inputs_seen = 0;
        self.weight_upper_bound = 0.0;
        self.reservoir_weight = 0.0;
        self.num_heavy = 0;
        self.num_marked_heavy = 0;
    }

    pub(super) fn tau(&self) -> f64 {
        let num_reservoir = self.samples.len() - self.num_heavy;
        if num_reservoir == 0 {
            0.0
        } else {
            self.reservoir_weight / num_reservoir as f64
        }
    }

    /// Returns an iterator over retained `(item, weight)` pairs in unspecified order.
    ///
    /// Heavy items keep their original weights. Reservoir items share an adjusted weight.
    #[must_use = "iterators are lazy and do nothing unless consumed"]
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&T, f64)> + '_ {
        let tau = self.tau();
        self.samples.iter().enumerate().map(move |(index, sample)| {
            let weight = if index < self.num_heavy {
                sample.weight
            } else {
                tau
            };
            (&sample.item, weight)
        })
    }

    /// Estimates the total weight of items in the stream that satisfy `predicate`.
    ///
    /// In exact mode, the estimate and both bounds equal the matching weight.
    /// In estimation mode, the bounds are heuristic and target two standard deviations.
    /// The reservoir sampling rate determines the correction for the finite population.
    ///
    /// # Cross-language compatibility
    ///
    /// In both modes, [`VarOptSubsetEstimate::total_weight`] gives the total stream weight.
    /// In exact mode, DataSketches Java and DataSketches C++ report only the matching weight.
    pub fn estimate_subset_sum(
        &self,
        mut predicate: impl FnMut(&T) -> bool,
    ) -> VarOptSubsetEstimate {
        let (heavy, reservoir) = self.samples.split_at(self.num_heavy);
        let total_weight = self.total_weight();
        let mut matching_heavy = WeightSum::default();
        for sample in heavy {
            if predicate(&sample.item) {
                matching_heavy.add(sample.weight);
            }
        }
        let matching_heavy_weight = matching_heavy.weight().min(total_weight);

        if reservoir.is_empty() {
            return VarOptSubsetEstimate {
                lower_bound: matching_heavy_weight,
                estimate: matching_heavy_weight,
                upper_bound: matching_heavy_weight,
                total_weight,
            };
        }

        let matching_reservoir = reservoir
            .iter()
            .filter(|sample| predicate(&sample.item))
            .count() as u64;
        let trials = reservoir.len() as u64;
        let population = self.num_inputs_seen - self.num_heavy as u64;
        let sampling_rate = trials as f64 / population as f64;
        let z = 2.0 * (1.0 - sampling_rate).sqrt();
        let lower = approximate_lower_bound_on_p(trials, matching_reservoir, z)
            .expect("matching count cannot exceed reservoir count");
        let upper = approximate_upper_bound_on_p(trials, matching_reservoir, z)
            .expect("matching count cannot exceed reservoir count");
        let estimated_fraction = matching_reservoir as f64 / trials as f64;
        let subset_weight = |fraction: f64| {
            let mut matching = matching_heavy;
            matching.add(self.reservoir_weight * fraction);
            matching.weight().min(total_weight)
        };
        let estimate = subset_weight(estimated_fraction);

        VarOptSubsetEstimate {
            lower_bound: subset_weight(lower).min(estimate),
            estimate,
            upper_bound: subset_weight(upper).max(estimate),
            total_weight,
        }
    }

    fn sift_down(&mut self, mut index: usize) {
        while index < self.num_heavy / 2 {
            let mut child = 2 * index + 1;
            let right = child + 1;
            if right < self.num_heavy && self.samples[right].weight < self.samples[child].weight {
                child = right;
            }
            if self.samples[index].weight <= self.samples[child].weight {
                break;
            }
            self.samples.swap(index, child);
            index = child;
        }
    }

    fn heapify(&mut self) {
        for index in (0..self.num_heavy / 2).rev() {
            self.sift_down(index);
        }
    }

    pub(super) fn from_parts(
        k: u32,
        num_inputs_seen: u64,
        samples: Vec<Sample<T>>,
        num_heavy: usize,
        reservoir_weight: f64,
        resize_factor: ResizeFactor,
        rng: SplitMix64,
    ) -> Self {
        let heavy = &samples[..num_heavy];
        let num_marked_heavy = heavy.iter().filter(|sample| sample.marked).count();
        let mut sketch = Self {
            rng,
            k,
            num_inputs_seen,
            weight_upper_bound: 0.0,
            reservoir_weight,
            num_heavy,
            num_marked_heavy,
            samples,
            resize_factor,
        };
        sketch.refresh_weight_upper_bound();
        if sketch.is_estimation_mode() {
            sketch.heapify();
        }
        sketch
    }

    fn sift_up(&mut self, mut index: usize) {
        while index > 0 {
            let parent = (index - 1) / 2;
            if self.samples[parent].weight <= self.samples[index].weight {
                break;
            }
            self.samples.swap(parent, index);
            index = parent;
        }
    }

    /// Moves the lightest heavy item to the front of the candidate range.
    /// The moved item keeps its exact weight until the sketch chooses an item to discard.
    /// The candidates with exact weights precede the existing reservoir items.
    fn move_min_to_candidates(&mut self) {
        self.num_heavy -= 1;
        self.samples.swap(0, self.num_heavy);
        self.num_marked_heavy -= usize::from(self.samples[self.num_heavy].marked);
        self.sift_down(0);
    }

    /// Returns the limit on reservoir weight needed to keep the total finite.
    ///
    /// Only the reservoir can gain weight from rounding during replay or downsampling.
    /// A finite upper bound already accounts for that rounding, so no additional limit applies.
    pub(super) fn reservoir_weight_limit(&self) -> f64 {
        if self.weight_upper_bound.is_finite() {
            return f64::MAX;
        }
        remaining_weight(self.heavy_weights())
            .expect("the heavy items alone must fit within the prechecked total weight")
    }

    fn downsample_one(&mut self, reservoir_start: usize, mut candidates: WeightSum) {
        while self.num_heavy > 0 {
            let num_candidates = self.samples.len() - self.num_heavy;
            let weight = self.samples[0].weight;
            // Start with at least two candidates.
            // Add another only if its weight would fall below the new threshold.
            // Dividing first avoids product overflow and rounding a subnormal threshold.
            if num_candidates >= 2
                && (weight / candidates.weight()) * (num_candidates - 1) as f64 >= 1.0
            {
                break;
            }
            candidates.add(weight);
            self.move_min_to_candidates();
        }

        let candidate_weight = candidates.weight().min(self.reservoir_weight_limit());
        let exact = &self.samples[self.num_heavy..reservoir_start];
        let num_reservoir = self.samples.len() - reservoir_start;
        let discard = if exact.is_empty() {
            None
        } else {
            choose_exact_discard(
                exact,
                num_reservoir,
                self.reservoir_weight,
                candidate_weight,
                self.rng.next_u64(),
            )
        };
        let discard = match discard {
            Some(index) => self.num_heavy + index,
            None => reservoir_start + self.rng.random_below(num_reservoir),
        };
        self.reservoir_weight = candidate_weight;
        self.samples.swap_remove(discard);
    }

    pub(super) fn decrease_k(&mut self) {
        debug_assert!(self.k > 1);
        self.k -= 1;
        if self.samples.len() > self.k as usize {
            if !self.is_estimation_mode() {
                self.heapify();
            }
            self.weight_upper_bound = self.weight_upper_bound.next_up();
            self.downsample_one(self.num_heavy, WeightSum::new(self.reservoir_weight));
        }
    }

    /// Adds an item after the caller has checked the total weight for the update or merge.
    /// Marks identify input reservoir items while the union treats them as heavy.
    pub(super) fn update_marked(&mut self, item: T, weight: f64, marked: bool) {
        self.num_inputs_seen = self
            .num_inputs_seen
            .checked_add(1)
            .expect("input count overflow");
        // Round the bound up to cover rounding in the new reservoir sum.
        // An infinite bound forces the next public update to check the represented weights.
        self.weight_upper_bound = (self.weight_upper_bound + weight).next_up();

        let num_reservoir = self.samples.len() - self.num_heavy;
        self.samples.push(Sample {
            item,
            weight,
            marked,
        });
        if num_reservoir == 0 {
            self.num_heavy += 1;
            self.num_marked_heavy += usize::from(marked);
            if self.samples.len() > self.k as usize {
                self.heapify();
                self.downsample_one(self.num_heavy, WeightSum::default());
            }
            return;
        }

        let last = self.samples.len() - 1;
        self.samples.swap(self.num_heavy, last);
        let is_minimum = self.num_heavy == 0 || weight <= self.samples[0].weight;
        let fits_reservoir = num_reservoir == 1
            || (weight / self.reservoir_weight) * ((num_reservoir - 1) as f64) < 1.0;
        let mut candidates = WeightSum::new(self.reservoir_weight);
        if is_minimum && fits_reservoir {
            candidates.add(weight);
            self.downsample_one(self.num_heavy + 1, candidates);
        } else {
            self.sift_up(self.num_heavy);
            self.num_heavy += 1;
            self.num_marked_heavy += usize::from(marked);
            self.downsample_one(self.num_heavy, candidates);
        }
    }

    fn check_weight_sum(&self, upper_bound: f64, weights: impl Iterator<Item = f64>) {
        if !(self.weight_upper_bound + upper_bound)
            .next_up()
            .is_finite()
        {
            let weights = self.represented_weights().chain(weights);
            assert!(remaining_weight(weights).is_some(), "total weight overflow");
        }
    }

    pub(super) fn check_merge_weight(&self, other: &Self) {
        self.check_weight_sum(other.weight_upper_bound, other.represented_weights());
    }

    fn update_positive(&mut self, item: T, weight: f64) {
        self.check_weight_sum(weight, std::iter::once(weight));
        self.update_marked(item, weight, false);
    }

    /// Updates the sketch with an item of weight `1.0`.
    ///
    /// # Panics
    ///
    /// Panics if the input count would exceed `u64::MAX` or the total weight would overflow.
    /// In either case, the sketch remains unchanged.
    pub fn update(&mut self, item: T) {
        self.update_positive(item, 1.0);
    }

    /// Updates the sketch with a weighted item.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidArgument`](crate::error::ErrorKind::InvalidArgument) if `weight` is non-positive or non-finite.
    ///
    /// # Panics
    ///
    /// Panics if the input count would exceed `u64::MAX` or the total weight would overflow.
    /// In either case, the sketch remains unchanged.
    pub fn update_with_weight(&mut self, item: T, weight: f64) -> Result<(), Error> {
        if weight <= 0.0 || !weight.is_finite() {
            return Err(Error::invalid_argument(format!(
                "weight must be positive and finite, got {weight}"
            )));
        }

        self.update_positive(item, weight);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::Sample;
    use super::choose_exact_discard;

    #[test]
    fn a_tiny_weight_keeps_its_share_of_draws_before_and_after_sampling_starts() {
        let sample = |weight| Sample {
            item: (),
            weight,
            marked: false,
        };
        let tiny = f64::EPSILON / 2.0;

        // With one slot and unit total weight, 2^-53 spans 2^11 draws.
        let initial = |draw| choose_exact_discard(&[sample(1.0), sample(tiny)], 0, 0.0, 1.0, draw);
        assert_eq!(initial(2047), Some(0));
        assert_eq!(initial(2048), Some(1));

        // Doubling the total halves that interval, whichever item is already in the reservoir.
        let tiny_incoming = |draw| choose_exact_discard(&[sample(tiny)], 1, 2.0, 2.0, draw);
        assert_eq!(tiny_incoming(1023), None);
        assert_eq!(tiny_incoming(1024), Some(0));

        let tiny_reservoir = |draw| choose_exact_discard(&[sample(2.0)], 1, tiny, 2.0, draw);
        assert_eq!(tiny_reservoir(1023), Some(0));
        assert_eq!(tiny_reservoir(1024), None);
    }
}
