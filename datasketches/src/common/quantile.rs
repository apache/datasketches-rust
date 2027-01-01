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

use crate::error::Error;

#[cfg(any(feature = "kll", feature = "quantiles"))]
#[derive(Debug, Clone)]
pub struct SortedViewEntry<T> {
    pub item: T,
    // Holds the individual weight until the view has accounted for both stream extrema.
    pub cumulative_weight: u64,
}

/// Replaces individual weights with inclusive prefix sums and returns the total weight.
#[cfg(any(feature = "kll", feature = "quantiles"))]
pub fn accumulate_weights<T>(entries: &mut [SortedViewEntry<T>]) -> u64 {
    let mut total_weight = 0;
    for entry in entries {
        total_weight += entry.cumulative_weight;
        entry.cumulative_weight = total_weight;
    }
    total_weight
}

#[inline]
pub fn validate_rank(rank: f64) -> Result<(), Error> {
    if !(0.0..=1.0).contains(&rank) {
        return Err(Error::invalid_argument(format!(
            "rank must be in [0.0, 1.0], got {rank}"
        )));
    }
    Ok(())
}

#[cfg(any(feature = "kll", feature = "quantiles", feature = "req"))]
pub fn validate_split_points<T: Ord>(split_points: &[T]) -> Result<(), Error> {
    for (index, pair) in split_points.windows(2).enumerate() {
        if pair[0] >= pair[1] {
            return Err(Error::invalid_argument(format!(
                "split points at indices {index} and {} must be strictly increasing",
                index + 1
            )));
        }
    }
    Ok(())
}

#[cfg(any(
    feature = "kll",
    feature = "quantiles",
    feature = "req",
    feature = "tdigest"
))]
#[inline]
pub fn pmf_from_cdf(mut buckets: Vec<f64>) -> Vec<f64> {
    for index in (1..buckets.len()).rev() {
        buckets[index] -= buckets[index - 1];
    }
    buckets
}

/// Returns the zero-based index of the lower quantile for a validated rank and a nonempty stream.
#[cfg(any(feature = "ddsketch", feature = "uddsketch"))]
#[inline]
pub fn lower_quantile_index(rank: f64, total_weight: u64) -> u64 {
    let last = total_weight - 1;
    if last < 1 << 53 {
        // Match the rounded f64 product used by sketches-java. For example, 0.95 * 100
        // rounds to 95 even though the exact product of the binary operands is below 95.
        return (rank * last as f64) as u64;
    }

    // Rounding a large index to f64 can move the quantile across a bucket boundary.
    // A normal rank is its 53-bit significand times 2^(exponent - 1075).
    let bits = rank.to_bits();
    let exponent = ((bits >> 52) & 0x7ff) as u32;
    if exponent == 0 {
        return 0;
    }
    let significand = (bits & 0x000f_ffff_ffff_ffff) | (1_u64 << 52);
    let product = u128::from(last) * u128::from(significand);
    product.checked_shr(1075 - exponent).unwrap_or(0) as u64
}
