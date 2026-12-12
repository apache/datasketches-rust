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

fn check_proportion_inputs(n: u64, k: u64) -> Result<(), Error> {
    if k > n {
        return Err(Error::invalid_argument(format!(
            "k cannot exceed n: k={k}, n={n}"
        )));
    }
    Ok(())
}

/// Abramowitz and Stegun, Handbook of Mathematical Functions, p. 299, Eq. 7.1.28.
///
/// For `x >= 0`, `erf(x) ≈ 1 - 1 / (1 + a1*x + ... + a6*x^6)^16`.
/// The absolute approximation error is at most `3e-7`.
/// For `x < 0`, use `erf(x) = -erf(-x)`.
///
/// DataSketches Java and C++ use the same formula and coefficients.
fn erf(x: f64) -> f64 {
    fn erf_of_nonneg(x: f64) -> f64 {
        let a1 = 0.0705230784;
        let a2 = 0.0422820123;
        let a3 = 0.0092705272;
        let a4 = 0.0001520143;
        let a5 = 0.0002765672;
        let a6 = 0.0000430638;
        let x2 = x * x;
        let x3 = x2 * x;
        let x4 = x2 * x2;
        let x5 = x2 * x3;
        let x6 = x3 * x3;
        let sum = 1.0 + (a1 * x) + (a2 * x2) + (a3 * x3) + (a4 * x4) + (a5 * x5) + (a6 * x6);
        let sum2 = sum * sum;
        let sum4 = sum2 * sum2;
        let sum8 = sum4 * sum4;
        let sum16 = sum8 * sum8;
        1.0 - (1.0 / sum16)
    }

    if x < 0.0 {
        -erf_of_nonneg(-x)
    } else {
        erf_of_nonneg(x)
    }
}

fn delta_of_num_stdevs(kappa: f64) -> f64 {
    fn normal_cdf(x: f64) -> f64 {
        0.5 * (1.0 + erf(x / 2.0_f64.sqrt()))
    }
    normal_cdf(-kappa)
}

/// Abramowitz and Stegun, Handbook of Mathematical Functions, p. 945, Eq. 26.5.22.
///
/// Approximates the quantile `x` of `Beta(a, b)` at the standard normal tail probability `P(Z >
/// yp)`.
/// The binomial bounds use `1 - x`, so the lower bound uses `yp = -num_std_devs` and the upper
/// bound uses `yp = +num_std_devs`.
///
/// DataSketches Java and C++ use the same formula and sign convention.
fn abramowitz_stegun_formula_26p5p22(a: f64, b: f64, yp: f64) -> f64 {
    let b2m1 = (2.0 * b) - 1.0;
    let a2m1 = (2.0 * a) - 1.0;
    let lambda = ((yp * yp) - 3.0) / 6.0;
    let reciprocal_sum = (1.0 / a2m1) + (1.0 / b2m1);
    let h = 2.0 / reciprocal_sum;
    let term1 = (yp * (h + lambda).sqrt()) / h;
    let term2 = (1.0 / b2m1) - (1.0 / a2m1);
    let term3 = (lambda + (5.0 / 6.0)) - (2.0 / (3.0 * h));
    let w = term1 - (term2 * term3);
    a / (a + (b * (2.0 * w).exp()))
}

/// Computes an approximate lower bound for an unknown binomial proportion.
///
/// # Errors
///
/// Returns [`ErrorKind::InvalidArgument`](crate::error::ErrorKind::InvalidArgument) if the number of successes `k` exceeds the number of trials `n`.
pub fn approximate_lower_bound_on_p(n: u64, k: u64, num_std_devs: f64) -> Result<f64, Error> {
    check_proportion_inputs(n, k)?;
    if n == 0 || k == 0 {
        Ok(0.0)
    } else if k == 1 {
        let delta = delta_of_num_stdevs(num_std_devs);
        Ok(1.0 - (1.0 - delta).powf(1.0 / n as f64))
    } else if k == n {
        let delta = delta_of_num_stdevs(num_std_devs);
        Ok(delta.powf(1.0 / n as f64))
    } else {
        let x = abramowitz_stegun_formula_26p5p22((n - k) as f64 + 1.0, k as f64, -num_std_devs);
        Ok(1.0 - x)
    }
}

/// Computes an approximate upper bound for an unknown binomial proportion.
///
/// # Errors
///
/// Returns [`ErrorKind::InvalidArgument`](crate::error::ErrorKind::InvalidArgument) if the number of successes `k` exceeds the number of trials `n`.
pub fn approximate_upper_bound_on_p(n: u64, k: u64, num_std_devs: f64) -> Result<f64, Error> {
    check_proportion_inputs(n, k)?;
    if n == 0 || k == n {
        Ok(1.0)
    } else if k == n - 1 {
        let delta = delta_of_num_stdevs(num_std_devs);
        Ok((1.0 - delta).powf(1.0 / n as f64))
    } else if k == 0 {
        let delta = delta_of_num_stdevs(num_std_devs);
        Ok(1.0 - delta.powf(1.0 / n as f64))
    } else {
        let x = abramowitz_stegun_formula_26p5p22((n - k) as f64, k as f64 + 1.0, num_std_devs);
        Ok(1.0 - x)
    }
}

#[cfg(test)]
mod tests {
    use googletest::assert_that;
    use googletest::prelude::near;

    use super::*;
    use crate::error::ErrorKind;

    #[test]
    fn rejects_invalid_proportion_counts() {
        for bound in [approximate_lower_bound_on_p, approximate_upper_bound_on_p] {
            assert_eq!(
                bound(1, 2, 2.0).unwrap_err().kind(),
                ErrorKind::InvalidArgument
            );
        }
    }

    #[test]
    fn computes_exact_proportion_edge_cases() {
        assert_eq!(approximate_lower_bound_on_p(0, 0, 2.0).unwrap(), 0.0);
        assert_eq!(approximate_upper_bound_on_p(0, 0, 2.0).unwrap(), 1.0);
        assert_eq!(approximate_lower_bound_on_p(10, 0, 2.0).unwrap(), 0.0);
        assert_eq!(approximate_upper_bound_on_p(10, 10, 2.0).unwrap(), 1.0);
    }

    #[test]
    fn matches_cross_language_proportion_reference_vectors() {
        const LOWER: [f64; 6] = [
            0.0,
            0.004592032688529923,
            0.04725537386564205,
            0.1396230607626959,
            0.2735831034867167,
            0.4692424353373485,
        ];
        const UPPER: [f64; 6] = [
            0.5307575646626514,
            0.7264168965132833,
            0.860376939237304,
            0.952744626134358,
            0.9954079673114701,
            1.0,
        ];

        for k in 0..=5 {
            let lower = approximate_lower_bound_on_p(5, k, 2.0).unwrap();
            let upper = approximate_upper_bound_on_p(5, k, 2.0).unwrap();
            assert_that!(lower, near(LOWER[k as usize], 1e-14));
            assert_that!(upper, near(UPPER[k as usize], 1e-14));
        }
    }
}
