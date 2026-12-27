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
use datasketches::common::NonNanFloat;
use datasketches::quantiles::QuantilesSketch;

use super::support::DEFAULT_K;
use super::support::prepared_sketch;

fn serialize(bencher: Bencher) {
    let sketch = prepared_sketch();
    bencher.bench_local(|| black_box(&sketch).serialize());
}

fn deserialize(bencher: Bencher) {
    let bytes = prepared_sketch().serialize();
    bencher.bench_local(|| {
        QuantilesSketch::<NonNanFloat<f64>>::deserialize(black_box(&bytes)).unwrap()
    });
}

fn reject_truncated_i64(bencher: Bencher) {
    let sketch = QuantilesSketch::new(DEFAULT_K).unwrap();
    let mut sketch = sketch.with_random_seed(19);
    for value in 0..100_000_i64 {
        sketch.update(value);
    }
    let mut bytes = sketch.serialize();
    bytes.pop();
    bencher.bench_local(|| QuantilesSketch::<i64>::deserialize(black_box(&bytes)).unwrap_err());
}

pub fn register(runner: &mut Runner) {
    runner.case("quantiles::serde::serialize", 200_000, serialize);
    runner.case("quantiles::serde::deserialize", 100_000, deserialize);
    runner.case(
        "quantiles::serde::reject_truncated_i64",
        2_000_000,
        reject_truncated_i64,
    );
}
