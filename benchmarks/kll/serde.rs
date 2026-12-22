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
use datasketches::kll::KllSketch;

use super::support::DEFAULT_K;
use super::support::prepared_sketch;

fn serialize(bencher: Bencher) {
    let sketch = prepared_sketch();
    bencher.bench_local(|| black_box(&sketch).serialize());
}

fn deserialize(bencher: Bencher) {
    let bytes = prepared_sketch().serialize();
    bencher.bench_local(|| KllSketch::<NonNanFloat<f64>>::deserialize(black_box(&bytes)).unwrap());
}

fn reject_truncated_i64(bencher: Bencher) {
    let mut sketch = KllSketch::new(DEFAULT_K).unwrap().with_random_seed(19);
    for value in 0..100_000_i64 {
        sketch.update(value);
    }
    let mut bytes = sketch.serialize();
    bytes.pop();
    bencher.bench_local(|| KllSketch::<i64>::deserialize(black_box(&bytes)).unwrap_err());
}

fn short_strings() -> KllSketch<String> {
    // An exact level of short keys whose encodings are smaller than a String on 64-bit targets.
    let mut sketch = KllSketch::new(DEFAULT_K).unwrap();
    for id in 0..192 {
        sketch.update(format!("device-{id:012}"));
    }
    sketch
}

fn serialize_short_strings(bencher: Bencher) {
    let sketch = short_strings();
    bencher.bench_local(|| black_box(&sketch).serialize());
}

fn deserialize_short_strings(bencher: Bencher) {
    let bytes = short_strings().serialize();
    bencher.bench_local(|| KllSketch::<String>::deserialize(black_box(&bytes)).unwrap());
}

pub fn register(runner: &mut Runner) {
    runner.case("kll::serde::serialize", 200_000, serialize);
    runner.case("kll::serde::deserialize", 100_000, deserialize);
    runner.case(
        "kll::serde::reject_truncated_i64",
        2_000_000,
        reject_truncated_i64,
    );
    runner.case(
        "kll::serde::serialize_short_strings",
        400_000,
        serialize_short_strings,
    );
    runner.case(
        "kll::serde::deserialize_short_strings",
        50_000,
        deserialize_short_strings,
    );
}
