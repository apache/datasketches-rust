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

use std::hint::black_box;

use benchmarks::Bencher;
use benchmarks::Runner;
use datasketches::kll::KllSketch;

use super::support::DEFAULT_K;
use super::support::build_sketch;
use super::support::values;

fn update(bencher: Bencher, len: usize) {
    let values = values(len);
    bencher.bench_local(|| build_sketch(black_box(&values)));
}

pub fn register(runner: &mut Runner) {
    for weight in [1_u64, 8, 64, 255, 256, 4096] {
        runner.case(format!("kll::update::weighted/{weight}"), 50, |b| {
            b.bench_local(|| {
                let mut sketch = KllSketch::new(DEFAULT_K).unwrap();
                for i in 0..50_000 {
                    sketch.update_with_weight(black_box((i * 919_i64) % 4093), weight);
                }
                assert_eq!(sketch.total_weight(), 50_000 * weight);
                sketch
            });
        });
    }
    for &(len, rounds) in &[(1_000, 30_000), (10_000, 2_000), (100_000, 100)] {
        runner.case(format!("kll::update::update/{len:?}"), rounds, |b| {
            update(b, len)
        });
    }
}
