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

mod a_not_b;
mod intersection;
mod jaccard_similarity;
mod sketch;
mod union;

use datasketches::tuple::DefaultUpdatePolicy;
use datasketches::tuple::TupleSketch;
use datasketches::tuple::TupleSketchBuilder;

fn sum(existing: &mut u64, incoming: &u64) {
    *existing += *incoming;
}

fn default_tuple_sketch_builder() -> TupleSketchBuilder<DefaultUpdatePolicy<u64>> {
    TupleSketchBuilder::new(DefaultUpdatePolicy::<u64>::default())
}

fn tuple_sketch_with_range(start: u64, count: u64) -> TupleSketch<DefaultUpdatePolicy<u64>> {
    let mut sketch = default_tuple_sketch_builder().build().unwrap();
    for i in 0..count {
        sketch.update(start + i, 1u64);
    }
    sketch
}
