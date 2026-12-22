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
use datasketches::uddsketch::UddSketch;
use rand::RngExt;
use rand::SeedableRng;
use rand::rngs::StdRng;

use crate::uddsketch::support::FINE_ALPHA;
use crate::uddsketch::support::FINE_MAX_BUCKETS;
use crate::uddsketch::support::values;

const ROWS_PER_PARTIAL: usize = 65_536;
const ROWS: usize = 4 * ROWS_PER_PARTIAL;

// Model a distributed reduction. Reuse the writer across partitions and pass each
// partial through the wire format before querying the combined distribution.
fn aggregate(bencher: Bencher, input: Vec<f64>) {
    bencher.bench_local(|| {
        let mut partial = UddSketch::new(FINE_MAX_BUCKETS, FINE_ALPHA).unwrap();
        let mut merged = UddSketch::new(FINE_MAX_BUCKETS, FINE_ALPHA).unwrap();
        for rows in black_box(&input).chunks_exact(ROWS_PER_PARTIAL) {
            partial.reset();
            for &value in rows {
                partial.update(value);
            }
            let bytes = partial.serialize();
            let received = UddSketch::deserialize(black_box(&bytes)).unwrap();
            merged.merge(&received).unwrap();
        }
        [0.5, 0.95, 0.99].map(|rank| merged.quantile(rank).unwrap().unwrap())
    });
}

pub fn register(runner: &mut Runner) {
    runner.case("uddsketch::aggregation::uniform", 40, |b| {
        let mut rng = StdRng::seed_from_u64(42);
        aggregate(b, (0..ROWS).map(|_| rng.random()).collect());
    });
    runner.case("uddsketch::aggregation::heavy_tail", 24, |b| {
        aggregate(b, values(ROWS));
    });
    runner.case("uddsketch::aggregation::low_cardinality", 50, |b| {
        let mut rng = StdRng::seed_from_u64(42);
        aggregate(
            b,
            (0..ROWS).map(|_| rng.random_range(0..32) as f64).collect(),
        );
    });
    runner.case("uddsketch::aggregation::ascending", 180, |b| {
        aggregate(b, (1..=ROWS).map(|n| n as f64).collect());
    });
    runner.case("uddsketch::aggregation::descending", 150, |b| {
        aggregate(b, (1..=ROWS).rev().map(|n| n as f64).collect());
    });
}
