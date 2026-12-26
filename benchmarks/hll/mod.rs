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

use benchmarks::Bencher;
use datasketches::hll::HllSketch;
use datasketches::hll::HllType;
use simple_hll::HyperLogLog;

mod aggregation;
mod serde;
mod union;
mod update;

// Both peers use 16,384 one-byte dense registers and their own hash and estimator.
const LG_K: u8 = 14;
type SimpleHll = HyperLogLog<{ LG_K as usize }>;

fn hll8() -> HllSketch {
    HllSketch::new(LG_K, HllType::Hll8).unwrap()
}

fn bench_estimate(bencher: Bencher, expected: usize, operation: impl Fn() -> f64) {
    let expected = expected as f64;
    bencher.bench_local(|| {
        let estimate = operation();
        // Catch missing inputs or partials without requiring the two estimators to agree.
        assert!(
            (estimate - expected).abs() < 0.06 * expected,
            "{estimate} vs {expected}"
        );
        estimate
    });
}

pub fn register(runner: &mut benchmarks::Runner) {
    aggregation::register(runner);
    serde::register(runner);
    union::register(runner);
    update::register(runner);
}
