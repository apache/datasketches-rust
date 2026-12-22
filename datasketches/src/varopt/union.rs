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
use std::fmt;

use super::sketch::VarOptSketch;
use super::sketch::WeightSum;
use crate::common::random::SplitMix64;
use crate::error::Error;

fn compare_thresholds(
    left_weight: f64,
    left_count: u64,
    right_weight: WeightSum,
    right_count: u64,
) -> Ordering {
    let left_denominator = left_count.max(1) as f64;
    let right_denominator = right_count.max(1) as f64;
    let left = left_weight / left_denominator;
    let right = right_weight.mean(right_denominator);
    if left == right && left.is_subnormal() {
        // Distinct subnormal thresholds can round to the same value.
        // Scaling by a power of two before division lets us compare them at normal precision.
        let left_scaled = (left_weight / f64::MIN_POSITIVE) / left_denominator;
        let right_scaled = (right_weight.weight() / f64::MIN_POSITIVE) / right_denominator;
        left_scaled.total_cmp(&right_scaled)
    } else {
        left.total_cmp(&right)
    }
}

/// Distributes the reservoir's total weight among `count` items.
/// The two possible weights are adjacent floating-point values.
/// Items receive the higher weight by uniform sampling without replacement.
pub(super) fn reservoir_weights(
    total: f64,
    count: usize,
    tau: f64,
) -> impl FnMut(&mut SplitMix64) -> f64 {
    // Fused multiply-add preserves the residual even when the weight spacing is subnormal.
    let remainder = (-tau).mul_add(count as f64, total);
    let (low, remainder) = if remainder < 0.0 {
        let low = tau.next_down();
        (low, (-low).mul_add(count as f64, total))
    } else {
        (tau, remainder)
    };
    let high = low.next_up();
    let mut num_high = (remainder / (high - low)) as usize;

    let mut remaining = count;
    move |rng| {
        let use_high =
            num_high == remaining || (num_high > 0 && rng.random_below(remaining) < num_high);
        remaining -= 1;
        if use_high {
            num_high -= 1;
            high
        } else {
            low
        }
    }
}

/// Union operator for VarOpt sketches.
///
/// The result retains at most [`max_k`](Self::max_k) items.
/// If any input sketch has already sampled its stream, the result may have a smaller capacity.
#[derive(Clone)]
pub struct VarOptUnion<T> {
    /// A sketch of the items retained by the input sketches.
    /// Marks identify items from input reservoirs that the gadget temporarily treats as heavy.
    pub(super) gadget: VarOptSketch<T>,
    pub(super) num_inputs_seen: u64,
    /// Combined reservoir weight of all input sketches with the largest sampling threshold.
    pub(super) outer_tau_numerator: WeightSum,
    /// Total number of reservoir items in input sketches with the largest sampling threshold.
    pub(super) outer_tau_denominator: u64,
}

impl<T> VarOptUnion<T> {
    /// Creates an empty union with the given maximum capacity.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidArgument`](crate::error::ErrorKind::InvalidArgument) if `max_k` is outside `1..=2_147_483_646`.
    pub fn new(max_k: u32) -> Result<Self, Error> {
        Ok(Self {
            gadget: VarOptSketch::new(max_k)?,
            num_inputs_seen: 0,
            outer_tau_numerator: WeightSum::default(),
            outer_tau_denominator: 0,
        })
    }

    /// Sets the seed for subsequent merges and result extraction.
    ///
    /// By default, each union draws its seed from a thread-local stream.
    /// To reproduce a result, use the same seed, capacity, input sketches, and merge order.
    /// This assumes the same crate version, toolchain, and platform.
    ///
    /// Cloning copies the generator state, and resetting the union keeps the stream going.
    /// Use distinct seeds for the union and its inputs to avoid correlated sampling decisions.
    /// [`Self::to_sketch`] uses a copy of the stream without advancing the union's generator.
    /// Serialization omits the generator state.
    pub fn with_random_seed(mut self, seed: u64) -> Self {
        self.gadget = self.gadget.with_random_seed(seed);
        self
    }

    /// Returns the configured maximum capacity of the union.
    pub fn max_k(&self) -> u32 {
        self.gadget.k()
    }

    /// Returns the number of stream items seen by all merged sketches.
    pub fn num_inputs_seen(&self) -> u64 {
        self.num_inputs_seen
    }

    /// Returns `true` if the union contains no stream items.
    pub fn is_empty(&self) -> bool {
        self.num_inputs_seen == 0
    }

    /// Returns the number of items retained by the union before result extraction.
    pub fn num_retained(&self) -> usize {
        self.gadget.num_retained()
    }

    /// Resets the union to an empty state with the same maximum capacity.
    pub fn reset(&mut self) {
        self.gadget.reset();
        self.num_inputs_seen = 0;
        self.outer_tau_numerator = WeightSum::default();
        self.outer_tau_denominator = 0;
    }

    /// Merges a sketch of any capacity into the union.
    ///
    /// Merging the same sketch twice counts its stream twice.
    /// Empty sketches have no effect.
    ///
    /// # Panics
    ///
    /// Panics if the input count would exceed `u64::MAX` or the total weight would overflow.
    /// In either case, the union remains unchanged.
    pub fn merge(&mut self, sketch: &VarOptSketch<T>)
    where
        T: Clone,
    {
        if sketch.is_empty() {
            return;
        }

        let num_inputs_seen = self
            .num_inputs_seen
            .checked_add(sketch.num_inputs_seen)
            .expect("VarOpt union input count overflow");
        self.gadget.check_merge_weight(sketch);

        let (heavy, reservoir) = sketch.samples.split_at(sketch.num_heavy);
        for sample in heavy {
            self.gadget
                .update_marked(sample.item.clone(), sample.weight, false);
        }

        if !reservoir.is_empty() {
            let count = reservoir.len();
            let ordering = compare_thresholds(
                sketch.reservoir_weight,
                count as u64,
                self.outer_tau_numerator,
                self.outer_tau_denominator,
            );
            if ordering.is_gt() {
                self.outer_tau_numerator = WeightSum::default();
                self.outer_tau_denominator = 0;
            }

            // Sum the weights in replay order so the reader can recover both parts of the sum.
            // This requires an exact gadget whose marked items share a threshold.
            let mut next_weight = reservoir_weights(sketch.reservoir_weight, count, sketch.tau());
            for sample in reservoir {
                let weight = next_weight(&mut self.gadget.rng);
                self.gadget.update_marked(sample.item.clone(), weight, true);
                if !ordering.is_lt() {
                    self.outer_tau_numerator.add(weight);
                    self.outer_tau_denominator += 1;
                }
            }
        }

        self.num_inputs_seen = num_inputs_seen;
    }

    /// Returns a new sketch representing the combined streams.
    ///
    /// The returned sketch's `k` may be smaller than [`max_k`](Self::max_k).
    /// The union remains available for subsequent merges.
    pub fn to_sketch(&self) -> VarOptSketch<T>
    where
        T: Clone,
    {
        let gadget = &self.gadget;
        let num_retained = gadget.num_retained();

        // An exact gadget can transfer its marked items directly to the result reservoir.
        // The marked items must share an input threshold.
        // Each unmarked item must weigh at least that much to remain heavy.
        let can_transfer_marks = gadget.num_marked_heavy > 0
            && !gadget.is_estimation_mode()
            && gadget.num_marked_heavy as u64 == self.outer_tau_denominator
            && gadget.samples.iter().all(|sample| {
                sample.marked
                    || !compare_thresholds(
                        sample.weight,
                        1,
                        self.outer_tau_numerator,
                        self.outer_tau_denominator,
                    )
                    .is_lt()
            });
        if can_transfer_marks {
            let mut samples = Vec::with_capacity(num_retained);
            samples.extend(
                gadget
                    .samples
                    .iter()
                    .filter(|sample| !sample.marked)
                    .cloned(),
            );
            let num_heavy = samples.len();
            samples.extend(
                gadget
                    .samples
                    .iter()
                    .filter(|sample| sample.marked)
                    .cloned(),
            );

            let outer_tau_numerator = self.outer_tau_numerator.weight();
            let mut result = VarOptSketch::from_parts(
                num_retained as u32,
                self.num_inputs_seen,
                samples,
                num_heavy,
                outer_tau_numerator,
                gadget.resize_factor,
                gadget.rng,
            );
            result.reservoir_weight = outer_tau_numerator.min(result.reservoir_weight_limit());
            return result;
        }

        let mut result = gadget.clone();
        if result.num_marked_heavy > 0 {
            // Reducing capacity raises the threshold until no previously sampled item is heavy.
            result.k = num_retained as u32;
            while result.num_marked_heavy > 0 {
                result.decrease_k();
            }
        }

        result.num_inputs_seen = self.num_inputs_seen;
        result
    }
}

impl<T> fmt::Debug for VarOptUnion<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VarOptUnion")
            .field("max_k", &self.max_k())
            .field("num_inputs_seen", &self.num_inputs_seen())
            .field("num_retained", &self.num_retained())
            .finish()
    }
}
