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
use datasketches::xor::XorFilter;
use datasketches::xor::XorFilterType;
use xorf::Filter;

use crate::xor::hashes;

fn query<F>(
    bencher: Bencher,
    cardinality: usize,
    present: bool,
    build: impl FnOnce(&[u64]) -> F,
    contains: impl Fn(&F, &u64) -> bool,
) {
    let keys = hashes(cardinality * 2);
    let (inserted, absent) = keys.split_at(cardinality);
    let filter = build(inserted);
    let queries = if present { inserted } else { absent };
    bencher.bench_local(|| {
        for key in queries {
            black_box(contains(&filter, key));
        }
    });
}

fn register_width<F: Filter<u64> + for<'a> From<&'a [u64]>>(
    runner: &mut Runner,
    bits: u8,
    kind: XorFilterType,
) {
    for (name, present) in [("present", true), ("absent", false)] {
        for (size, rounds) in [(16_384, 10_000), (50_000, 3_000)] {
            runner.compare_peers(
                &format!("xor::query::{bits}_{name}/{size}"),
                rounds,
                &[
                    ("DataSketches", &|b| {
                        query(
                            b,
                            size,
                            present,
                            |keys| XorFilter::from_hashes(keys, kind).unwrap(),
                            |filter, key| filter.contains_hash(black_box(*key)),
                        )
                    }),
                    ("xorf", &|b| {
                        query(
                            b,
                            size,
                            present,
                            |keys| F::from(keys),
                            |filter, key| filter.contains(black_box(key)),
                        )
                    }),
                ],
            );
        }
    }
}

pub fn register(runner: &mut Runner) {
    register_width::<xorf::Xor8>(runner, 8, XorFilterType::Xor8);
    register_width::<xorf::Xor16>(runner, 16, XorFilterType::Xor16);
    register_width::<xorf::Xor32>(runner, 32, XorFilterType::Xor32);
}
