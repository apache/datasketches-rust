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

//! Four-point Lagrange interpolation for the HLL correction tables. The X coordinates must be
//! strictly increasing.

pub fn using_x_and_y_tables<const N: usize>(xs: &[f64; N], ys: &[f64; N], x: f64) -> f64 {
    // Most coupon counts fall near the start of this short table.
    let upper = xs.iter().take_while(|&&knot| knot <= x).count();
    interpolate(xs, x, upper, |i| ys[i])
}

pub fn using_x_arr_and_y_stride(xs: &[f64], stride: f64, x: f64) -> f64 {
    let mut lo = 0;
    let mut hi = xs.len() - 1;
    while lo + 1 < hi {
        let mid = (lo + hi) / 2;
        if xs[mid] <= x {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    interpolate(xs, x, hi, |i| stride * i as f64)
}

fn interpolate(xs: &[f64], x: f64, upper: usize, y: impl Fn(usize) -> f64) -> f64 {
    debug_assert!(xs.len() >= 4);
    let last = xs.len() - 1;
    debug_assert!(xs[0] <= x && x <= xs[last]);
    if x == xs[last] {
        return y(last);
    }

    // Center the four points on the interval containing x, clipping at the table ends.
    let start = upper.saturating_sub(2).min(xs.len() - 4);
    let x0 = xs[start];
    let x1 = xs[start + 1];
    let x2 = xs[start + 2];
    let x3 = xs[start + 3];

    let term = |i: usize, a: f64, b: f64, c: f64| {
        let xi = xs[start + i];
        let numerator = (x - a) * (x - b) * (x - c);
        let denominator = (xi - a) * (xi - b) * (xi - c);
        y(start + i) * numerator / denominator
    };

    term(0, x1, x2, x3) + term(1, x0, x2, x3) + term(2, x0, x1, x3) + term(3, x0, x1, x2)
}
