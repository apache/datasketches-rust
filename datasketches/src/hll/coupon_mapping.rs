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

//! Coupon-count correction for the 26-bit slot encoding. These points come from the start of the
//! DataSketches C++ interpolation table.
//!
//! <https://github.com/apache/datasketches-cpp/blob/5a055521/hll/include/CubicInterpolation-internal.hpp>

// A sparse set has at most 2^(lg_k - 3) slots and lg_k is at most 21.
// The last reachable interval is [160_000, 300_000). Four-point interpolation
// also needs the next knot at 600_000.
pub static X_ARR: [f64; 8] = [
    0.0, 1.0, 20.0, 400.0, 8_000.0, 160_000.0, 300_000.0, 600_000.0,
];

pub static Y_ARR: [f64; 8] = [
    0.0,
    1.0,
    20.000_000_943_740_26,
    400.000_396_371_338_4,
    8_000.158_929_460_209,
    160_063.606_776_375_96,
    300_223.707_159_766_35,
    600_895.593_385_617,
];
