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

use datasketches::error::ErrorKind;
use datasketches::varopt::VarOptSketch;
use datasketches::varopt::VarOptUnion;

mod sketch;
mod union;

fn make_sketch(k: u32, inputs: impl IntoIterator<Item = (usize, f64)>) -> VarOptSketch<usize> {
    let mut sketch = VarOptSketch::new(k).unwrap();
    for (item, weight) in inputs {
        sketch.update_with_weight(item, weight).unwrap();
    }
    sketch
}

fn samples_by_item(sketch: &VarOptSketch<usize>) -> Vec<(usize, f64)> {
    let mut samples: Vec<_> = sketch
        .iter()
        .map(|(&item, weight)| (item, weight))
        .collect();
    samples.sort_unstable_by_key(|&(item, _)| item);
    samples
}

#[test]
fn sketches_and_unions_reject_zero_capacity() {
    assert_eq!(
        VarOptSketch::<usize>::new(0).unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        VarOptUnion::<usize>::new(0).unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
}

#[test]
fn with_random_seed_makes_sampling_and_merging_reproducible() {
    let build = |seed| {
        // Splitting 128 units across 31 slots also exercises randomized rounding during merge.
        let mut sketch = VarOptSketch::new(31).unwrap().with_random_seed(seed);
        for item in 0..128 {
            sketch.update(item);
        }
        sketch
    };
    let input = build(42);
    let samples = samples_by_item(&input);
    assert_eq!(samples, samples_by_item(&build(42)));
    assert_ne!(samples, samples_by_item(&build(43)));

    let merge = |max_k, seed| {
        let mut union = VarOptUnion::new(max_k).unwrap().with_random_seed(seed);
        union.merge(&input);
        union.to_sketch()
    };
    let samples = samples_by_item(&merge(16, 7));
    assert_eq!(samples, samples_by_item(&merge(16, 7)));
    assert_ne!(samples, samples_by_item(&merge(16, 8)));

    // When all samples fit, the result must carry the union's stream into later updates.
    let update_result = |seed| {
        let mut result = merge(31, seed);
        for item in 128..256 {
            result.update(item);
        }
        samples_by_item(&result)
    };
    let samples = update_result(7);
    assert_eq!(samples, update_result(7));
    assert_ne!(samples, update_result(8));
}
