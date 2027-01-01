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

//! Layout-agnostic primitives shared by Theta-family sketches.

#[allow(dead_code)] // proportion bounds are only used by Theta and Tuple Jaccard similarity
pub mod binomial_bounds;
#[cfg(feature = "theta")]
pub mod bounds_on_ratios;
#[allow(dead_code)] // compact and read-only flags are only used by Theta and Tuple codecs
pub mod constants;
pub mod fold_hash;
pub mod hash_table;
pub mod sort;

use self::constants::MAX_THETA;
use crate::common::NumStdDev;

pub(super) fn theta_fraction(theta: u64) -> f64 {
    theta as f64 / MAX_THETA as f64
}

pub(super) fn estimate(num_retained: usize, theta: u64) -> f64 {
    if theta == MAX_THETA {
        return num_retained as f64;
    }
    num_retained as f64 / theta_fraction(theta)
}

pub(super) fn lower_bound(num_retained: usize, theta: u64, num_std_dev: NumStdDev) -> f64 {
    if theta == MAX_THETA {
        return num_retained as f64;
    }
    binomial_bounds::lower_bound(num_retained as u64, theta_fraction(theta), num_std_dev)
        .expect("theta should always be valid")
}

pub(super) fn upper_bound(num_retained: usize, theta: u64, num_std_dev: NumStdDev) -> f64 {
    if theta == MAX_THETA {
        return num_retained as f64;
    }
    // Empty sketches report MAX_THETA. A sampled stream can retain zero entries
    // and still have a positive upper bound.
    binomial_bounds::upper_bound(
        num_retained as u64,
        theta_fraction(theta),
        num_std_dev,
        false,
    )
    .expect("theta should always be valid")
}
