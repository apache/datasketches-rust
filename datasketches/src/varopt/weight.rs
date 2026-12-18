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

/// Returns the largest weight that can be added without rounding the total to infinity.
///
/// Returns `None` if the total already rounds to infinity.
/// Near the overflow threshold, even a compensated sum can change when the heap reorders items.
/// Exact subtraction in units of the smallest subnormal (`2^-1074`) removes this dependence.
pub fn remaining_weight(weights: impl Iterator<Item = f64>) -> Option<f64> {
    const WORD_BITS: usize = u64::BITS as usize;
    const FRACTION_BITS: usize = f64::MANTISSA_DIGITS as usize - 1;
    const IMPLICIT_BIT: u64 = 1 << FRACTION_BITS;
    const TOP: usize = (f64::MAX_EXP - f64::MIN_EXP) as usize + f64::MANTISSA_DIGITS as usize;
    const HALF_ULP: usize = TOP - f64::MANTISSA_DIGITS as usize - 1;

    // The midpoint 2^1024 - 2^970 rounds to infinity, so start one unit below it.
    let mut remaining = [u64::MAX; TOP.div_ceil(WORD_BITS)];
    remaining[TOP / WORD_BITS] = (1 << (TOP % WORD_BITS)) - 1;
    remaining[HALF_ULP / WORD_BITS] -= 1 << (HALF_ULP % WORD_BITS);

    for weight in weights {
        let bits = weight.to_bits();
        let exponent = (bits >> FRACTION_BITS) as usize;
        let mut significand = bits & (IMPLICIT_BIT - 1);
        if exponent != 0 {
            significand |= IMPLICIT_BIT;
        }
        // Subnormals and the smallest normals have the same spacing.
        let shift = exponent.saturating_sub(1);
        let mut debit = u128::from(significand) << (shift % WORD_BITS);
        let mut words = remaining[shift / WORD_BITS..].iter_mut();
        while debit != 0 {
            let word = words.next()?;
            let (difference, borrow) = word.overflowing_sub(debit as u64);
            *word = difference;
            debit = (debit >> WORD_BITS) + u128::from(borrow);
        }
    }

    // Keep the leading 53 bits to round down to the largest weight that fits.
    // For normal values, the implicit leading bit adds one to the stored exponent.
    let top = remaining.iter().rposition(|&word| word != 0).unwrap_or(0);
    let bits = (top + 1) * WORD_BITS - remaining[top].leading_zeros() as usize;
    let shift = bits.saturating_sub(f64::MANTISSA_DIGITS as usize);
    let index = shift / WORD_BITS;
    let pair = u128::from(remaining[index]) | (u128::from(remaining[index + 1]) << WORD_BITS);
    let significand = (pair >> (shift % WORD_BITS)) as u64;
    Some(f64::from_bits(
        ((shift as u64) << FRACTION_BITS) + significand,
    ))
}
