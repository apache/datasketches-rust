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
use datasketches::aos::ArrayOfStringsUnionBuilder;
use datasketches::aos::CompactArrayOfStringsSketch;

fn build_union(rows: u64) -> datasketches::aos::ArrayOfStringsUnion {
    let mut sketch = ArrayOfStringsSketchBuilder::default()
        .lg_k(14)
        .build()
        .unwrap();
    let values = ["a", "b", "c"];
    for key in 0..rows {
        sketch.update(key, values).unwrap();
    }
    let mut union = ArrayOfStringsUnionBuilder::default()
        .lg_k(12)
        .build()
        .unwrap();
    union.update(&sketch).unwrap();
    union
}

fn serialize_union(bencher: Bencher, rows: u64, ordered: bool, direct: bool) {
    let union = build_union(rows);
    if direct {
        bencher.bench_local(|| black_box(&union).serialize(ordered));
    } else {
        bencher.bench_local(|| black_box(&union).to_sketch(ordered).serialize());
    }
}

fn deserialize_compact(bencher: Bencher, ordered: bool) {
    let mut sketch = ArrayOfStringsSketchBuilder::default()
        .lg_k(12)
        .build()
        .unwrap();
    for key in 0..10_000_u64 {
        sketch.update(key, ["a", "b", "c"]).unwrap();
    }
    let bytes = sketch.compact(ordered).serialize();

    bencher.bench_local(|| {
        black_box(CompactArrayOfStringsSketch::deserialize(black_box(&bytes)).unwrap())
    });
}

pub fn register(runner: &mut Runner) {
    for (rows, rounds) in [(100, 200_000), (20_000, 4_000)] {
        for ordered in [false, true] {
            let order = if ordered { "ordered" } else { "unordered" };
            runner.compare(
                &format!("aos::serde::union::{order}/{rows}"),
                rounds,
                &[
                    ("via_compact", &|b| {
                        serialize_union(b, rows, ordered, false);
                    }),
                    ("direct", &|b| {
                        serialize_union(b, rows, ordered, true);
                    }),
                ],
            );
        }
    }

    runner.case("aos::serde::deserialize/ordered", 12_000, |b| {
        deserialize_compact(b, true);
    });
    runner.case("aos::serde::deserialize/unordered", 6_000, |b| {
        deserialize_compact(b, false);
    });
}
