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

use std::hash::Hash;
use std::hint::black_box;

use benchmarks::Bencher;
use benchmarks::Runner;
use datasketches::hash::value::raw_bytes;
use datasketches::hll::Coupon;
use datasketches::hll::HllSketch;
use datasketches::hll::HllType;
use datasketches::hll::HllUnion;

use super::LG_K;
use super::SimpleHll;
use super::bench_estimate;
use super::hll8;
use crate::hash_inputs::ITEMS;
use crate::hash_inputs::bytes_32_values;
use crate::hash_inputs::bytes_64_values;
use crate::hash_inputs::u64_pair;
use crate::hash_inputs::variable_byte_slices;

fn u64(bencher: Bencher) {
    bencher.bench_local(|| {
        let mut sketch = HllSketch::new(12, HllType::Hll8).unwrap();
        for value in 0..ITEMS as u64 {
            sketch.update(black_box(value));
        }
        black_box(sketch)
    });
}

fn u64_tuple(bencher: Bencher) {
    bencher.bench_local(|| {
        let mut sketch = HllSketch::new(12, HllType::Hll8).unwrap();
        for value in 0..ITEMS as u64 {
            sketch.update(black_box(u64_pair(value)));
        }
        black_box(sketch)
    });
}

fn bytes_32(bencher: Bencher) {
    let values = bytes_32_values();

    bencher.bench_local(|| {
        let mut sketch = HllSketch::new(12, HllType::Hll8).unwrap();
        for value in &values {
            sketch.update(raw_bytes::from_slice(black_box(value)));
        }
        black_box(sketch)
    });
}

fn variable_bytes(bencher: Bencher) {
    let values = bytes_64_values();
    let keys = variable_byte_slices(&values);

    bencher.bench_local(|| {
        let mut sketch = HllSketch::new(12, HllType::Hll8).unwrap();
        for &key in &keys {
            sketch.update(raw_bytes::from_slice(black_box(key)));
        }
        black_box(sketch)
    });
}

fn prefixed_bytes(bencher: Bencher) {
    let values = bytes_64_values();
    let keys = variable_byte_slices(&values);

    bencher.bench_local(|| {
        let mut sketch = HllSketch::new(12, HllType::Hll8).unwrap();
        for &key in &keys {
            sketch.update(black_box(key));
        }
        black_box(sketch)
    });
}

fn distinct<T: Hash>(
    runner: &mut Runner,
    name: &str,
    rounds: usize,
    inputs: impl Fn() -> Vec<T>,
    reads: usize,
) {
    runner.compare_peers(
        name,
        rounds,
        &[
            ("DataSketches", &|b| {
                distinct_values(
                    b,
                    inputs(),
                    reads,
                    hll8,
                    |s, v| s.update(v),
                    HllSketch::estimate,
                )
            }),
            ("simple_hll", &|b| {
                distinct_values(
                    b,
                    inputs(),
                    reads,
                    SimpleHll::new,
                    SimpleHll::add_object,
                    SimpleHll::estimate,
                )
            }),
        ],
    );
}

fn distinct_values<T, S>(
    bencher: Bencher,
    values: Vec<T>,
    reads: usize,
    new: impl Fn() -> S,
    update: impl Fn(&mut S, &T),
    estimate: impl Fn(&S) -> f64,
) {
    bench_estimate(bencher, values.len() * reads, || {
        let mut sketch = new();
        for value in black_box(&values) {
            update(&mut sketch, value);
        }
        (0..reads).map(|_| estimate(black_box(&sketch))).sum()
    });
}

fn raw_str(bencher: Bencher, update: impl Fn(&mut HllSketch, &[String])) {
    let values: Vec<_> = (0..100_000).map(|i| format!("user-{i:012}")).collect();
    bench_estimate(bencher, values.len(), || {
        let mut sketch = hll8();
        update(&mut sketch, black_box(&values));
        sketch.estimate()
    });
}

fn post_union_coupons(bencher: Bencher, update: impl Fn(&mut HllSketch, &[Coupon])) {
    let mut union = HllUnion::new(LG_K).unwrap();
    for range in [0..3_000_u64, 3_000..6_000] {
        let mut part = hll8();
        for value in range {
            part.update(value);
        }
        union.update(&part);
    }
    let base = union.to_sketch(HllType::Hll8);
    let coupons: Vec<_> = (10_000..110_000_u64).map(Coupon::from_value).collect();
    bench_estimate(bencher, 106_000, || {
        let mut sketch = base.clone();
        update(&mut sketch, black_box(&coupons));
        sketch.estimate()
    });
}

// Reuse precomputed coupons across repeated builds.
fn precomputed_coupons(bencher: Bencher, update: impl Fn(&mut HllSketch, &[Coupon])) {
    let coupons: Vec<_> = (0..1_000_000_u64).map(Coupon::from_value).collect();
    bench_estimate(bencher, coupons.len(), || {
        let mut sketch = hll8();
        update(&mut sketch, black_box(&coupons));
        sketch.estimate()
    });
}

// Batches of 8,192 values at `lg_k` 14 match DataFusion's default batch size and
// `approx_distinct` precision. Each implementation hashes its inputs inside the loop.
fn u64_batches(bencher: Bencher, hll_type: HllType, update: impl Fn(&mut HllSketch, &[u64])) {
    let values: Vec<_> = (0..400_000_u64).collect();
    bench_estimate(bencher, values.len(), || {
        let mut sketch = HllSketch::new(LG_K, hll_type).unwrap();
        for batch in black_box(&values).chunks(8_192) {
            update(&mut sketch, batch);
        }
        sketch.estimate()
    });
}

fn scalar_update(sketch: &mut HllSketch, batch: &[u64]) {
    for &value in batch {
        sketch.update(value);
    }
}

fn batch_update(sketch: &mut HllSketch, batch: &[u64]) {
    sketch.update_with_coupons(batch.iter().copied().map(Coupon::from_value));
}

pub fn register(runner: &mut Runner) {
    runner.case("hll::update::u64", 6_000, u64);
    runner.case("hll::update::u64_pair", 5_500, u64_tuple);
    runner.case("hll::update::bytes_32", 2_000, bytes_32);
    runner.case("hll::update::variable_bytes", 2_000, variable_bytes);
    runner.case("hll::update::prefixed_bytes", 1_600, prefixed_bytes);

    // A single cached read is close to loop overhead. Compare one and 32 reads
    // after the same build, with the same number of rounds at each size.
    for (rows, reads, rounds) in [
        (100, 1, 525_000),
        (100, 32, 525_000),
        (10_000, 1, 9_500),
        (100_000, 1, 800),
        (100_000, 32, 800),
        (1_000_000, 1, 120),
    ] {
        distinct(
            runner,
            &format!("hll::update::u64/{rows}/estimates/{reads}"),
            rounds,
            || (0..rows as u64).collect(),
            reads,
        );
    }
    distinct(
        runner,
        "hll::update::str/100000",
        400,
        || (0..100_000).map(|i| format!("user-{i:012}")).collect(),
        1,
    );

    runner.compare(
        "hll::update::raw_str/100000",
        400,
        &[
            ("scalar", &|b| {
                raw_str(b, |sketch, values| {
                    for v in values {
                        sketch.update(raw_bytes::from_str(v));
                    }
                })
            }),
            ("batch", &|b| {
                raw_str(b, |sketch, values| {
                    sketch.update_with_coupons(
                        values
                            .iter()
                            .map(|v| Coupon::from_value(raw_bytes::from_str(v))),
                    );
                })
            }),
            ("buffered", &|b| {
                raw_str(b, |sketch, values| {
                    let mut buf = [Coupon::from_value(0_u64); 256];
                    for chunk in values.chunks(buf.len()) {
                        for (coupon, v) in buf.iter_mut().zip(chunk) {
                            *coupon = Coupon::from_value(raw_bytes::from_str(v));
                        }
                        sketch.update_with_coupons(buf[..chunk.len()].iter().copied());
                    }
                })
            }),
        ],
    );

    runner.compare(
        "hll::update::post_union_coupons/100000",
        1_500,
        &[
            ("scalar", &|b| {
                post_union_coupons(b, |sketch, coupons| {
                    for &coupon in coupons {
                        sketch.update_with_coupon(coupon);
                    }
                })
            }),
            ("batch", &|b| {
                post_union_coupons(b, |sketch, coupons| {
                    sketch.update_with_coupons(coupons.iter().copied());
                })
            }),
        ],
    );

    runner.compare(
        "hll::update::prehashed/1000000",
        300,
        &[
            ("scalar", &|b| {
                precomputed_coupons(b, |sketch, coupons| {
                    for &coupon in coupons {
                        sketch.update_with_coupon(coupon);
                    }
                })
            }),
            ("batch", &|b| {
                precomputed_coupons(b, |sketch, coupons| {
                    sketch.update_with_coupons(coupons.iter().copied());
                })
            }),
        ],
    );

    for (label, hll_type, rounds) in [
        ("hll4", HllType::Hll4, 100),
        ("hll6", HllType::Hll6, 150),
        ("hll8", HllType::Hll8, 250),
    ] {
        let scalar = |b| u64_batches(b, hll_type, scalar_update);
        let batch = |b| u64_batches(b, hll_type, batch_update);
        let name = format!("hll::update::u64_batches/{label}");
        runner.compare(&name, rounds, &[("scalar", &scalar), ("batch", &batch)]);
    }
}
