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
use std::ops::Range;

use benchmarks::Bencher;
use benchmarks::Runner;
use datasketches::aod::ArrayOfNumbersCombiner;
use datasketches::aod::ArrayOfNumbersIntersection;
use datasketches::aod::ArrayOfNumbersSketch;
use datasketches::aod::ArrayOfNumbersSketchBuilder;
use datasketches::aod::ArrayOfNumbersSketchView;

struct Sum;

impl ArrayOfNumbersCombiner<f64> for Sum {
    fn combine(&self, existing: &mut [f64], incoming: &[f64]) {
        for (value, delta) in existing.iter_mut().zip(incoming) {
            *value += delta;
        }
    }
}

fn sketch(keys: Range<u64>, width: u8) -> ArrayOfNumbersSketch<f64> {
    let mut sketch = ArrayOfNumbersSketchBuilder::default()
        .lg_k(12)
        .num_values(width)
        .build::<f64>()
        .unwrap();
    let values = vec![1.0; usize::from(width)];
    for key in keys {
        sketch.update(key, &values).unwrap();
    }
    sketch
}

fn intersect(
    bencher: Bencher,
    left: ArrayOfNumbersSketchView<'_, f64>,
    right: ArrayOfNumbersSketchView<'_, f64>,
    matches: usize,
) {
    bencher.bench_local(|| {
        let mut intersection = ArrayOfNumbersIntersection::new(left.num_values(), Sum).unwrap();
        intersection.update(black_box(left)).unwrap();
        intersection.update(black_box(right)).unwrap();
        let result = intersection.to_sketch(true).unwrap();
        assert_eq!(result.num_retained(), matches);
        result
    });
}

pub fn register(runner: &mut Runner) {
    // Reuse exact inputs for independent intersections, including ordered result materialization.
    for (width, mutable, compact, small_first, large_first) in [
        (3, 2_800, 3_300, 20_000, 8_000),
        (255, 120, 220, 8_000, 800),
    ] {
        runner.case(
            format!("aod::intersection::mutable/{width}"),
            mutable,
            |b| {
                let left = sketch(0..4096, width);
                let right = sketch(2048..6144, width);
                intersect(b, left.as_view(), right.as_view(), 2048);
            },
        );
        for (left_count, right_count, rounds) in [
            (4096, 4096, compact),
            (128, 4096, small_first),
            (4096, 128, large_first),
        ] {
            runner.case(
                format!("aod::intersection::compact_ordered/{width}/{left_count}x{right_count}"),
                rounds,
                |b| {
                    let overlap = left_count.min(right_count) / 2;
                    let start = left_count - overlap;
                    let left = sketch(0..left_count, width).compact(true);
                    let right = sketch(start..start + right_count, width).compact(true);
                    intersect(b, left.as_view(), right.as_view(), overlap as usize);
                },
            );
        }
    }
}
