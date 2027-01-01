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

use crate::uddsketch::support::DEFAULT_ALPHA;
use crate::uddsketch::support::prepared_sketch;
use crate::uddsketch::support::values;

fn quantile(bencher: Bencher, max_buckets: u32, rank: f64) {
    let sketch = prepared_sketch(100_000, max_buckets);
    bencher.bench_local(|| {
        black_box(&sketch)
            .quantile(black_box(rank))
            .unwrap()
            .unwrap()
    });
}

fn quantiles(bencher: Bencher, sketch: &UddSketch, ranks: &[f64]) {
    bencher.bench_local(|| {
        black_box(sketch)
            .quantiles(black_box(ranks))
            .unwrap()
            .unwrap()
    });
}

pub fn register(runner: &mut Runner) {
    for &((max_buckets, rank), rounds) in &[
        ((512, 0.5), 6_000_000),
        ((512, 0.99), 10_000_000),
        ((2_048, 0.5), 2_400_000),
    ] {
        runner.case(
            format!("uddsketch::query::quantile/{max_buckets}/{rank}"),
            rounds,
            |b| quantile(b, max_buckets, rank),
        );
    }

    // Upper-tail requests should only visit the high end of the positive store.
    // Repeated endpoints leave just one rank that needs a bucket lookup.
    let tail: [f64; 11] = [
        0.90, 0.95, 0.97, 0.98, 0.99, 0.995, 0.999, 0.9995, 0.9999, 0.99995, 0.99999,
    ];
    let endpoints: [f64; 11] = [0.0, 0.0, 0.0, 0.0, 0.0, 0.5, 1.0, 1.0, 1.0, 1.0, 1.0];
    let shapes: [(&str, &[f64]); 6] = [
        ("tail-sorted", &[0.9, 0.95, 0.99, 0.999, 0.9999]),
        ("tail-unsorted", &[0.99, 0.9, 0.9999, 0.95, 0.999]),
        ("dashboard", &[0.5, 0.9, 0.95, 0.99, 0.999]),
        ("tail-ten", &tail[..10]),
        ("tail-eleven", &tail),
        ("endpoints-eleven", &endpoints),
    ];
    for (label, budget, alpha, rounds) in [
        ("standard", 2_048, DEFAULT_ALPHA, 1_000_000),
        ("fine", 16_384, 1e-4, 380_000),
    ] {
        for (shape, ranks) in shapes {
            runner.case(
                format!("uddsketch::query::quantiles/{label}/{shape}"),
                rounds,
                |b| {
                    let mut sketch = UddSketch::new(budget, alpha).unwrap();
                    for value in values(100_000) {
                        sketch.update(value);
                    }
                    quantiles(b, &sketch, ranks);
                },
            );
        }
    }

    for (n, rounds) in [(100, 50_000), (1_000, 5_000)] {
        for order in ["sorted", "unsorted"] {
            runner.case(
                format!("uddsketch::query::quantiles/grid/{n}/{order}"),
                rounds,
                |b| {
                    let mut ranks: Vec<_> = (1..=n).map(|i| i as f64 / (n + 1) as f64).collect();
                    if order == "unsorted" {
                        for i in 0..n {
                            ranks.swap(i, (13 * i + 7) % n);
                        }
                    }
                    quantiles(b, &prepared_sketch(100_000, 2_048), &ranks);
                },
            );
        }
    }

    runner.case("uddsketch::query::quantiles/unit-counts", 4_000_000, |b| {
        // Distinct, well-separated keys let the scalar lookup index directly.
        let mut sketch = UddSketch::new(16_384, 1e-4).unwrap();
        for i in 0..1_024 {
            sketch.update((f64::from(i) / 512.0).exp());
        }
        quantiles(b, &sketch, &[0.5, 0.95, 0.99]);
    });
}
