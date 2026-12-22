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

use std::io;
use std::path::Path;

use datasketches::varopt::VarOptSketch;
use datasketches::varopt::VarOptUnion;

use crate::N_STD;
use crate::write_snapshot;

pub fn generate(output_dir: &Path) -> io::Result<()> {
    for n in N_STD {
        let mut sketch = VarOptSketch::new(32).unwrap();
        for item in 1..=n as i64 {
            sketch.update(item);
        }
        write_snapshot(
            output_dir,
            &format!("varopt_sketch_long_n{n}_rust.sk"),
            &sketch.serialize(),
        )?;
    }

    let mut exact = VarOptSketch::new(1024).unwrap();
    for i in 1..=200 {
        exact
            .update_with_weight(i.to_string(), 1000.0 / f64::from(i))
            .unwrap();
    }
    write_snapshot(
        output_dir,
        "varopt_sketch_string_exact_rust.sk",
        &exact.serialize(),
    )?;

    let mut sampled = VarOptSketch::<i64>::new(1024).unwrap();
    for item in 0..2000 {
        sampled.update(item);
    }
    for (item, weight) in [(-1, 100_000.0), (-2, 110_000.0), (-3, 120_000.0)] {
        sampled.update_with_weight(item, weight).unwrap();
    }
    write_snapshot(
        output_dir,
        "varopt_sketch_long_sampling_rust.sk",
        &sampled.serialize(),
    )?;

    let mut union = VarOptUnion::<f64>::new(128).unwrap();
    write_snapshot(
        output_dir,
        "varopt_union_double_empty_rust.sk",
        &union.serialize(),
    )?;

    let mut exact = VarOptSketch::new(16).unwrap();
    exact.update_with_weight(42.0, 8.0).unwrap();
    union.merge(&exact);
    write_snapshot(
        output_dir,
        "varopt_union_double_exact_rust.sk",
        &union.serialize(),
    )?;

    let mut first = VarOptSketch::new(16).unwrap();
    for item in 0..32 {
        first.update(f64::from(item));
    }
    first.update_with_weight(-1.0, 1024.0).unwrap();

    let mut second = VarOptSketch::new(16).unwrap();
    for item in 0..64 {
        second.update(f64::from(item));
    }

    union.reset();
    union.merge(&first);
    union.merge(&second);
    write_snapshot(
        output_dir,
        "varopt_union_double_sampling_rust.sk",
        &union.serialize(),
    )
}
