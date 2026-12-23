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

// Merge the support of both CDFs. Update both sides at a shared value, and consume
// every occurrence before comparing the right-continuous CDFs at that value.
pub(crate) fn delta<'a, T: Ord + 'a>(
    left: impl Iterator<Item = (&'a T, u64)>,
    right: impl Iterator<Item = (&'a T, u64)>,
    left_weight: u64,
    right_weight: u64,
) -> Option<f64> {
    if left_weight == 0 || right_weight == 0 {
        return None;
    }

    let mut left = left.peekable();
    let mut right = right.peekable();
    let mut left_cumulative = 0;
    let mut right_cumulative = 0;
    let mut max_difference = 0;
    while let Some(value) = match (left.peek(), right.peek()) {
        (Some(&(l, _)), Some(&(r, _))) => Some(l.min(r)),
        (Some(&(value, _)), None) | (None, Some(&(value, _))) => Some(value),
        (None, None) => None,
    } {
        while let Some((_, cumulative)) = left.next_if(|&(item, _)| item == value) {
            left_cumulative = cumulative;
        }
        while let Some((_, cumulative)) = right.next_if(|&(item, _)| item == value) {
            right_cumulative = cumulative;
        }
        // Subtract the rank numerators before rounding to f64. Nearly equal rates with
        // large stream weights can otherwise round to the same value.
        let l = u128::from(left_cumulative) * u128::from(right_weight);
        let r = u128::from(right_cumulative) * u128::from(left_weight);
        max_difference = max_difference.max(l.abs_diff(r));
    }

    Some(max_difference as f64 / (u128::from(left_weight) * u128::from(right_weight)) as f64)
}

pub(crate) fn threshold(
    left_retained: usize,
    right_retained: usize,
    left_rank_error: f64,
    right_rank_error: f64,
    p_value: f64,
) -> Result<Option<f64>, Error> {
    if !(p_value > 0.0 && p_value < 1.0) {
        return Err(Error::invalid_argument("p_value must be between 0 and 1"));
    }
    if left_retained == 0 || right_retained == 0 {
        return Ok(None);
    }
    // Evaluate log(p/2) as log(p) - log(2) to avoid underflow for the smallest p-values.
    let alpha_factor = (-0.5 * (p_value.ln() - std::f64::consts::LN_2)).sqrt();
    let sample_factor = (1.0 / left_retained as f64 + 1.0 / right_retained as f64).sqrt();
    Ok(Some(
        alpha_factor * sample_factor + left_rank_error + right_rank_error,
    ))
}
