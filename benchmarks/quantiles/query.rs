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
use datasketches::common::SearchCriteria;
use datasketches::quantiles::QuantilesFloat;

use super::support::prepared_sketch;

fn rank(bencher: Bencher) {
    let sketch = prepared_sketch();
    let item = QuantilesFloat::<f64>::new(500_000.0).unwrap();
    bencher.bench_local(|| black_box(&sketch).rank(black_box(&item), SearchCriteria::Inclusive));
}

fn quantile(bencher: Bencher, rank: f64) {
    let sketch = prepared_sketch();
    bencher.bench_local(|| black_box(&sketch).quantile(black_box(rank), SearchCriteria::Inclusive));
}

fn sorted_view_quantile(bencher: Bencher) {
    let view = prepared_sketch().sorted_view();
    bencher.bench_local(|| black_box(&view).quantile(black_box(0.5), SearchCriteria::Inclusive));
}

fn batch_quantiles(bencher: Bencher) {
    let sketch = prepared_sketch();
    let ranks = [0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.99];
    bencher
        .bench_local(|| black_box(&sketch).quantiles(black_box(&ranks), SearchCriteria::Inclusive));
}

pub fn register(runner: &mut Runner) {
    runner.case("quantiles::query::rank", 8_000_000, rank);
    for &(rank, rounds) in &[(0.0, 100_000_000), (0.5, 100_000), (1.0, 100_000_000)] {
        runner.case(
            format!("quantiles::query::quantile/{rank:?}"),
            rounds,
            |b| quantile(b, rank),
        );
    }
    runner.case(
        "quantiles::query::sorted_view_quantile",
        40_000_000,
        sorted_view_quantile,
    );
    runner.case(
        "quantiles::query::batch_quantiles",
        100_000,
        batch_quantiles,
    );
}
