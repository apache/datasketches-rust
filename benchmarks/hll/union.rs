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
use datasketches::hll::HllType;
use datasketches::hll::HllUnion;

use super::LG_K;
use super::SimpleHll;
use super::bench_estimate;

fn build_partials<S>(
    count: usize,
    rows: usize,
    new: impl Fn() -> S,
    update: impl Fn(&mut S, u64),
) -> Vec<S> {
    (0..count)
        .map(|partial| {
            let mut sketch = new();
            for value in partial * rows..(partial + 1) * rows {
                update(&mut sketch, value as u64);
            }
            sketch
        })
        .collect()
}

fn partials(lg_k: u8, count: usize, rows: usize) -> Vec<HllSketch> {
    build_partials(
        count,
        rows,
        || HllSketch::new(lg_k, HllType::Hll8).unwrap(),
        HllSketch::update,
    )
}

const PARTIALS: usize = 64;

fn simple_partials(rows: usize) -> Vec<SimpleHll> {
    build_partials(PARTIALS, rows, SimpleHll::new, |s, v| s.add_object(&v))
}

fn compare_merges(runner: &mut Runner, rows: usize, memory_rounds: usize, wire_rounds: usize) {
    let distinct = PARTIALS * rows;
    runner.compare_peers(
        &format!("hll::union::memory/{PARTIALS}x{rows}"),
        memory_rounds,
        &[
            ("DataSketches", &|b| {
                let sketches = partials(LG_K, PARTIALS, rows);
                bench_estimate(b, distinct, || {
                    let mut union = HllUnion::new(LG_K).unwrap();
                    for sketch in black_box(&sketches) {
                        union.update(sketch);
                    }
                    union.estimate()
                });
            }),
            ("simple_hll", &|b| {
                let sketches = simple_partials(rows);
                bench_estimate(b, distinct, || {
                    let mut union = SimpleHll::new();
                    for sketch in black_box(&sketches) {
                        union.merge(sketch);
                    }
                    union.estimate()
                });
            }),
        ],
    );
    // Encode once per repetition. Each round consumes the library's own wire format.
    runner.compare_peers(
        &format!("hll::union::serialized/{PARTIALS}x{rows}"),
        wire_rounds,
        &[
            ("DataSketches", &|b| {
                let inputs: Vec<_> = partials(LG_K, PARTIALS, rows)
                    .iter()
                    .map(HllSketch::serialize)
                    .collect();
                bench_estimate(b, distinct, || {
                    let mut union = HllUnion::new(LG_K).unwrap();
                    for bytes in black_box(&inputs) {
                        union.update(&HllSketch::deserialize(bytes).unwrap());
                    }
                    union.estimate()
                });
            }),
            ("simple_hll", &|b| {
                let inputs: Vec<_> = simple_partials(rows)
                    .iter()
                    .map(|s| borsh::to_vec(s).unwrap())
                    .collect();
                bench_estimate(b, distinct, || {
                    let mut union = SimpleHll::new();
                    for bytes in black_box(&inputs) {
                        union.merge_borsh_reader(&mut bytes.as_slice()).unwrap();
                    }
                    union.estimate()
                });
            }),
        ],
    );
}

fn empty_from_dense(bencher: Bencher, lg_k: u8) {
    let source = partials(lg_k, 1, 1 << lg_k).pop().unwrap();
    bencher.bench_local(|| {
        let mut union = HllUnion::new(lg_k).unwrap();
        union.update(black_box(&source));
        black_box(union)
    });
}

fn recreated_small_partials(bencher: Bencher, lg_k: u8) {
    let partials = partials(lg_k, 400, 200);
    bencher.bench_local(|| {
        let mut sketch = HllSketch::new(lg_k, HllType::Hll8).unwrap();
        for partial in black_box(&partials) {
            let mut union = HllUnion::new(lg_k).unwrap();
            union.update(&sketch);
            union.update(partial);
            sketch = union.to_sketch(HllType::Hll8);
        }
        black_box(sketch.estimate());
        black_box(sketch)
    });
}

fn persistent_small_partials(bencher: Bencher, lg_k: u8) {
    let partials = partials(lg_k, 400, 200);
    bencher.bench_local(|| {
        let mut union = HllUnion::new(lg_k).unwrap();
        for partial in black_box(&partials) {
            union.update(partial);
        }
        black_box(union.estimate());
        black_box(union.to_sketch(HllType::Hll8))
    });
}

fn dense_partials(bencher: Bencher, lg_k: u8) {
    let partials = partials(lg_k, 16, (1 << lg_k) / 4);
    bencher.bench_local(|| {
        let mut union = HllUnion::new(lg_k).unwrap();
        for partial in black_box(&partials) {
            union.update(partial);
        }
        black_box(union.estimate());
        black_box(union.to_sketch(HllType::Hll8))
    });
}

fn dense_partials_with_queries(bencher: Bencher, lg_k: u8) {
    let partials = partials(lg_k, 16, (1 << lg_k) / 4);
    bencher.bench_local(|| {
        let mut union = HllUnion::new(lg_k).unwrap();
        for partial in black_box(&partials) {
            union.update(partial);
            black_box(union.estimate());
        }
        black_box(union.to_sketch(HllType::Hll8))
    });
}

fn downsampled_dense_partials(bencher: Bencher, lg_k: u8) {
    let partials = partials(lg_k + 1, 16, (1 << lg_k) / 2);
    bencher.bench_local(|| {
        let mut union = HllUnion::new(lg_k).unwrap();
        for partial in black_box(&partials) {
            union.update(partial);
        }
        black_box(union.estimate());
        black_box(union.to_sketch(HllType::Hll8))
    });
}

pub fn register(runner: &mut Runner) {
    compare_merges(runner, 100, 16_000, 12_000);
    compare_merges(runner, 100_000, 13_000, 5_500);
    for &(lg_k, rounds) in &[(12, 2_000_000), (18, 70_000)] {
        runner.case(
            format!("hll::union::empty_from_dense/{lg_k:?}"),
            rounds,
            |b| empty_from_dense(b, lg_k),
        );
    }
    for &(lg_k, rounds) in &[(12, 500), (18, 90)] {
        runner.case(
            format!("hll::union::recreated_small_partials/{lg_k:?}"),
            rounds,
            |b| recreated_small_partials(b, lg_k),
        );
    }
    for &(lg_k, rounds) in &[(12, 500), (18, 300)] {
        runner.case(
            format!("hll::union::persistent_small_partials/{lg_k:?}"),
            rounds,
            |b| persistent_small_partials(b, lg_k),
        );
    }
    for &(lg_k, rounds) in &[(12, 80_000), (18, 700)] {
        runner.case(
            format!("hll::union::dense_partials/{lg_k:?}"),
            rounds,
            |b| dense_partials(b, lg_k),
        );
    }
    for &(lg_k, rounds) in &[(12, 7_000), (18, 60)] {
        runner.case(
            format!("hll::union::dense_partials_with_queries/{lg_k:?}"),
            rounds,
            |b| dense_partials_with_queries(b, lg_k),
        );
    }
    for &(lg_k, rounds) in &[(12, 6_000), (18, 80)] {
        runner.case(
            format!("hll::union::downsampled_dense_partials/{lg_k:?}"),
            rounds,
            |b| downsampled_dense_partials(b, lg_k),
        );
    }
}
