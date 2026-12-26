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
use datasketches::hll::HllSketch;
use rand::RngExt;
use rand::SeedableRng;
use rand::rngs::StdRng;

use super::SimpleHll;
use super::bench_estimate;
use super::hll8;

fn many_small_groups<S: Clone>(
    bencher: Bencher,
    new: impl Fn() -> S,
    update: impl Fn(&mut S, u64),
    estimate: impl Fn(&S) -> f64,
) {
    const GROUPS: usize = 50_000;
    let mut rng = StdRng::seed_from_u64(7);
    let inputs: Vec<_> = (0..400_000_u64)
        .map(|value| (value, rng.random_range(0..GROUPS)))
        .collect();
    bench_estimate(bencher, inputs.len(), || {
        let mut groups = vec![new(); GROUPS];
        for &(value, group) in black_box(&inputs) {
            update(&mut groups[group], value);
        }
        groups.iter().map(&estimate).sum()
    });
}

pub fn register(runner: &mut Runner) {
    runner.compare_peers(
        "hll::aggregation::many_small/50000",
        45,
        &[
            ("DataSketches", &|b| {
                many_small_groups(b, hll8, HllSketch::update, HllSketch::estimate)
            }),
            ("simple_hll", &|b| {
                many_small_groups(
                    b,
                    SimpleHll::new,
                    |s, v| s.add_object(&v),
                    SimpleHll::estimate,
                )
            }),
        ],
    );
}
