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

use datasketches::aos::ArrayOfStringsSketchBuilder;

use crate::N_STD;
use crate::write_snapshot;

pub fn generate(output_dir: &Path) -> io::Result<()> {
    for n in N_STD {
        // Single-string summaries keyed by a single-element multi-string key.
        let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
        for i in 0..n {
            sketch
                .update_with_string_key([i.to_string()], [format!("value{i}")])
                .unwrap();
        }
        write_snapshot(
            output_dir,
            &format!("aos_1_n{n}_rust.sk"),
            &sketch.compact(true).serialize(),
        )?;

        // Three-string summaries keyed by a single-element multi-string key.
        let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
        for i in 0..n {
            sketch
                .update_with_string_key(
                    [i.to_string()],
                    [format!("a{i}"), format!("b{i}"), format!("c{i}")],
                )
                .unwrap();
        }
        write_snapshot(
            output_dir,
            &format!("aos_3_n{n}_rust.sk"),
            &sketch.compact(true).serialize(),
        )?;

        // Single-string summaries keyed by a two-element multi-string key.
        let mut sketch = ArrayOfStringsSketchBuilder::default().build().unwrap();
        for i in 0..n {
            sketch
                .update_with_string_key(
                    [format!("key{i}"), format!("subkey{}", i % 10)],
                    [format!("value{i}")],
                )
                .unwrap();
        }
        write_snapshot(
            output_dir,
            &format!("aos_multikey_n{n}_rust.sk"),
            &sketch.compact(true).serialize(),
        )?;
    }

    // Non-empty sketch with no retained entries (sampling screens the single update).
    let mut non_empty_no_entries = ArrayOfStringsSketchBuilder::default()
        .sampling_probability(0.01)
        .build()
        .unwrap();
    non_empty_no_entries
        .update_with_string_key(["key1"], ["value1"])
        .unwrap();
    write_snapshot(
        output_dir,
        "aos_1_non_empty_no_entries_rust.sk",
        &non_empty_no_entries.compact(true).serialize(),
    )?;

    // Unicode keys and summaries including supplementary code points.
    let mut unicode = ArrayOfStringsSketchBuilder::default().build().unwrap();
    unicode
        .update_with_string_key(
            ["\u{0D0A4}", "\u{C5F4}\u{C1E0}"],
            ["\u{BC38}\u{B958}", "\u{AC12}"],
        )
        .unwrap();
    unicode
        .update_with_string_key(
            ["\u{1F511}", "\u{1F5DD}\u{FE0F}"],
            ["\u{1F4E6}", "\u{1F381}"],
        )
        .unwrap();
    unicode
        .update_with_string_key(
            [
                "\u{043A}\u{043B}\u{044E}\u{0447}1",
                "\u{043A}\u{043B}\u{044E}\u{0447}2",
            ],
            [
                "\u{0446}\u{0435}\u{043D}\u{0438}\u{0442}\u{044C}1",
                "\u{0446}\u{0435}\u{043D}\u{0438}\u{0442}\u{044C}2",
            ],
        )
        .unwrap();
    write_snapshot(
        output_dir,
        "aos_unicode_rust.sk",
        &unicode.compact(true).serialize(),
    )?;

    // Empty-string keys and summaries.
    let mut empty_strings = ArrayOfStringsSketchBuilder::default().build().unwrap();
    empty_strings
        .update_with_string_key([""], ["empty_key_value"])
        .unwrap();
    empty_strings
        .update_with_string_key(["empty_value_key"], [""])
        .unwrap();
    empty_strings
        .update_with_string_key(["", ""], ["", ""])
        .unwrap();
    write_snapshot(
        output_dir,
        "aos_empty_strings_rust.sk",
        &empty_strings.compact(true).serialize(),
    )?;

    Ok(())
}
