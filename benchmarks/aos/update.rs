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
use datasketches::aos::ArrayOfStringsSketchBuilder;
use datasketches::hash::value::raw_bytes;

use crate::hash_inputs::ITEMS;
use crate::hash_inputs::bytes_32_values;
use crate::hash_inputs::bytes_64_values;
use crate::hash_inputs::variable_byte_slices;

/// A fixed three-string summary carried by each retained key.
fn summary(i: u64) -> [String; 3] {
    [format!("a{i}"), format!("b{i}"), format!("c{i}")]
}

fn update_u64<const N: usize>(bencher: Bencher) {
    let summary: Vec<String> = (0..N).map(|i| format!("s{i}")).collect();
    bencher.bench_local(|| {
        let mut sketch = ArrayOfStringsSketchBuilder::default()
            .lg_k(14)
            .build()
            .unwrap();
        for value in 0..ITEMS as u64 {
            sketch
                .update(
                    black_box(value),
                    summary.iter().take(N).cloned().collect::<Vec<_>>(),
                )
                .unwrap();
        }
        black_box(sketch)
    });
}

fn bytes_32_3(bencher: Bencher) {
    let values = bytes_32_values();

    bencher.bench_local(|| {
        let mut sketch = ArrayOfStringsSketchBuilder::default()
            .lg_k(14)
            .build()
            .unwrap();
        for (i, value) in values.iter().enumerate() {
            sketch
                .update(raw_bytes::from_slice(black_box(value)), summary(i as u64))
                .unwrap();
        }
        black_box(sketch)
    });
}

fn variable_bytes_3(bencher: Bencher) {
    let values = bytes_64_values();
    let keys = variable_byte_slices(&values);

    bencher.bench_local(|| {
        let mut sketch = ArrayOfStringsSketchBuilder::default()
            .lg_k(14)
            .build()
            .unwrap();
        for (i, &key) in keys.iter().enumerate() {
            sketch
                .update(raw_bytes::from_slice(black_box(key)), summary(i as u64))
                .unwrap();
        }
        black_box(sketch)
    });
}

pub fn register(runner: &mut Runner) {
    runner.case("aos::update::u64/1", 3_000, update_u64::<1>);
    runner.case("aos::update::u64/3", 2_500, update_u64::<3>);
    runner.case("aos::update::bytes_32/3", 2_000, bytes_32_3);
    runner.case("aos::update::variable_bytes/3", 1_500, variable_bytes_3);
}
