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

use crate::uddsketch::support::prepared_sketch;

fn quantile(bencher: Bencher, max_buckets: u32, rank: f64) {
    let sketch = prepared_sketch(100_000, max_buckets);
    bencher.bench_local(|| {
        black_box(&sketch)
            .quantile(black_box(rank))
            .unwrap()
            .unwrap()
    });
}

fn quantiles(bencher: Bencher, rank_count: usize, unsorted: bool) {
    let sketch = prepared_sketch(100_000, 2_048);
    let mut ranks: Vec<_> = (1..=rank_count)
        .map(|i| i as f64 / (rank_count + 1) as f64)
        .collect();
    if unsorted {
        // Preserve the same percentile ranks but request them in a nonmonotonic order.
        for i in 0..rank_count {
            ranks.swap(i, (13 * i + 7) % rank_count);
        }
    }
    bencher.bench_local(|| {
        black_box(&sketch)
            .quantiles(black_box(&ranks))
            .unwrap()
            .unwrap()
    });
}

pub fn register(runner: &mut Runner) {
    for (rank_count, rounds) in [(5, 400_000), (100, 20_000), (1_000, 2_000)] {
        for unsorted in [false, true] {
            let order = if unsorted { "unsorted" } else { "sorted" };
            runner.case(
                format!("uddsketch::query::quantiles/2048/{rank_count}/{order}"),
                rounds,
                move |b| quantiles(b, rank_count, unsorted),
            );
        }
    }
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
}
