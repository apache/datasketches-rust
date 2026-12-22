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
use std::iter;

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

fn encode_partial(sketch: &mut UddSketch, rows: &[f64]) -> Vec<u8> {
    sketch.reset();
    for &value in rows {
        sketch.update(value);
    }
    sketch.serialize()
}

// Model a distributed reduction. Reuse the writer across partitions and pass each
// partial through the wire format before querying the combined distribution.
fn aggregate(bencher: Bencher, input: Vec<f64>) {
    bencher.bench_local(|| {
        let mut partial = UddSketch::new(FINE_MAX_BUCKETS, FINE_ALPHA).unwrap();
        let mut merged = UddSketch::new(FINE_MAX_BUCKETS, FINE_ALPHA).unwrap();
        for rows in black_box(&input).chunks_exact(ROWS_PER_PARTIAL) {
            let bytes = encode_partial(&mut partial, rows);
            let received = UddSketch::deserialize(black_box(&bytes)).unwrap();
            merged.merge(&received).unwrap();
        }
        merged.quantiles(&[0.5, 0.95, 0.99]).unwrap().unwrap()
    });
}

// Reuse each partition's writer across groups and pass only the encoded partials to the reducer.
fn grouped(bencher: Bencher, partitions: usize, groups_per_partition: usize) {
    const ROWS_PER_GROUP: usize = 2_048;
    let rows_per_partition = ROWS_PER_GROUP * groups_per_partition;
    let input = values(rows_per_partition * partitions);
    bencher.bench_local(|| {
        let mut groups = vec![Vec::new(); groups_per_partition];
        for partition in black_box(&input).chunks_exact(rows_per_partition) {
            let mut writer = UddSketch::new(FINE_MAX_BUCKETS, FINE_ALPHA).unwrap();
            let chunks = partition.chunks_exact(ROWS_PER_GROUP);
            for (group, rows) in groups.iter_mut().zip(chunks) {
                group.push(encode_partial(&mut writer, rows));
            }
        }
        for group in groups {
            let partials = black_box(&group)
                .iter()
                .map(|bytes| UddSketch::deserialize(bytes).unwrap());
            let merged = UddSketch::merge_all(partials).unwrap().unwrap();
            black_box(merged.quantile(0.95).unwrap().unwrap());
        }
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

    for (partitions, groups, rounds) in [(4, 32, 32), (64, 8, 6)] {
        runner.case(
            format!("uddsketch::aggregation::grouped/{partitions}/{groups}"),
            rounds,
            |b| grouped(b, partitions, groups),
        );
    }

    // A large first group leaves a large index behind for the remaining groups.
    for (rows, rounds) in [(32, 110), (1_024, 110)] {
        runner.case(
            format!("uddsketch::aggregation::skewed_groups/{rows}"),
            rounds,
            |b| {
                let input = values(ROWS_PER_PARTIAL);
                let (large, small) = input.split_at(ROWS_PER_PARTIAL / 2);
                b.bench_local(|| {
                    let mut sketch = UddSketch::new(FINE_MAX_BUCKETS, FINE_ALPHA).unwrap();
                    for group in iter::once(large).chain(small.chunks_exact(rows)) {
                        black_box(encode_partial(&mut sketch, black_box(group)));
                    }
                });
            },
        );
    }
}
