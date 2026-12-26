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

use benchmarks::Runner;
use datasketches::xor::XorFilter;
use datasketches::xor::XorFilterBuilder;
use datasketches::xor::XorFilterType;

use crate::xor::hashes;

// Repeated values model a column batch with four rows per distinct hash.
fn repeated_hashes(rows: usize) -> Vec<u64> {
    hashes(rows / 4).into_iter().cycle().take(rows).collect()
}

fn register_width<F: for<'a> From<&'a [u64]>>(
    runner: &mut Runner,
    bits: u8,
    kind: XorFilterType,
    size: usize,
    rounds: usize,
) {
    runner.compare_peers(
        &format!("xor::build::{bits}_distinct/{size}"),
        rounds,
        &[
            ("DataSketches", &|b| {
                let keys = hashes(size);
                b.bench_local(|| XorFilter::from_hashes(&keys, kind).unwrap());
            }),
            ("xorf", &|b| {
                let keys = hashes(size);
                b.bench_local(|| F::from(keys.as_slice()));
            }),
        ],
    );
    runner.compare_peers(
        &format!("xor::build::{bits}_deduplicate/{size}"),
        rounds,
        &[
            ("DataSketches", &|b| {
                let keys = repeated_hashes(size);
                b.bench_local(|| {
                    XorFilterBuilder::new(kind)
                        .update_hashes(keys.iter().copied())
                        .build()
                        .unwrap()
                });
            }),
            ("xorf", &|b| {
                let keys = repeated_hashes(size);
                b.bench_local(|| {
                    // Include the caller's deduplication, as for DataSketches.
                    let mut distinct = keys.clone();
                    distinct.sort_unstable();
                    distinct.dedup();
                    F::from(distinct.as_slice())
                });
            }),
        ],
    );
}

pub fn register(runner: &mut Runner) {
    for (size, rounds) in [(1_000, 60_000), (16_384, 2_000), (1_000_000, 12)] {
        register_width::<xorf::Xor8>(runner, 8, XorFilterType::Xor8, size, rounds);
        register_width::<xorf::Xor16>(runner, 16, XorFilterType::Xor16, size, rounds);
        register_width::<xorf::Xor32>(runner, 32, XorFilterType::Xor32, size, rounds);
    }
}
