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

//! ArrayOfStrings extends Theta distinct-count estimation with variable-size UTF-8 string-array
//! summaries stored alongside each retained key. Each update supplies a key together with a slice
//! of strings, and repeated updates of the same key replace the retained summary in full.
//!
//! # Cross-language hashing
//!
//! For cross-language use, apply the following input conventions to keys:
//!
//! * Use [`raw_bytes`](crate::hash::value::raw_bytes) for UTF-8 string and byte-slice keys, and
//!   [`canonical_float`](crate::hash::value::canonical_float) for floating-point keys.
//! * Use `i64`/`u64` for 64-bit integers and [`sign_extend`](crate::hash::value::sign_extend) for
//!   narrower integers.
//!
//! For multi-string keys use [`ArrayOfStringsSketch::update_with_string_key`], which joins the key
//! elements with `,`, hashes the joined string as UTF-16LE with XXH64 seeded `0x7A3CCA71`, and then
//! hashes the result with the sketch's own update seed. Skip empty string and byte-slice keys
//! before updating the sketch.
//!
//! # Cross-language compatibility
//!
//! `ArrayOfStrings` shares the compact Tuple binary format (`Family::TUPLE`, `sketch_type = 1`)
//! used by DataSketches Java's `ArrayOfStringsTupleSketch`, DataSketches C++'s
//! `compact_array_of_strings_tuple_sketch`, and the ArrayOfStrings summary in DataSketches Go.
//!
//! * Summary strings are stored as raw UTF-8 bytes. Rust requires valid UTF-8 on both update and
//!   deserialization. DataSketches C++ and Go accept arbitrary bytes in summary payloads and
//!   perform no UTF-8 validation on read, and DataSketches Java replaces malformed sequences with
//!   `U+FFFD`. Use valid UTF-8 for sketches shared across languages.
//! * Multi-string keys are hashed as UTF-16LE code units. Rust keys must be valid UTF-8 and are
//!   encoded directly, while DataSketches Java and Go replace malformed input with `U+FFFD` and
//!   DataSketches C++ accepts arbitrary bytes. Keys with different byte encodings therefore hash
//!   differently and must not be exchanged.
//! * Each summary may carry at most `127` strings; longer arrays are rejected at update time in all
//!   implementations.
//!
//! # Examples
//!
//! ```
//! use datasketches::aos::ArrayOfStringsSketchBuilder;
//!
//! let mut sketch = ArrayOfStringsSketchBuilder::default().build()?;
//! sketch.update("user-1", ["red", "large"])?;
//! sketch.update("user-1", ["blue", "small"])?;
//!
//! let compact = sketch.compact(true);
//! let entry = compact.iter().next().unwrap();
//! assert_eq!(entry.summary().values(), &["blue", "small"]);
//! # Ok::<(), datasketches::error::Error>(())
//! ```

mod fdt;
mod sketch;
mod summary;

pub use self::fdt::FdtSketch;
pub use self::fdt::Group;
pub use self::sketch::ArrayOfStringsANotB;
pub use self::sketch::ArrayOfStringsEntry;
pub use self::sketch::ArrayOfStringsIntersection;
pub use self::sketch::ArrayOfStringsSketch;
pub use self::sketch::ArrayOfStringsSketchBuilder;
pub use self::sketch::ArrayOfStringsSketchView;
pub use self::sketch::ArrayOfStringsUnion;
pub use self::sketch::ArrayOfStringsUnionBuilder;
pub use self::sketch::CompactArrayOfStringsSketch;
pub use self::summary::ArrayOfStringsSummary;
pub use self::summary::MAX_NUM_STRINGS;
pub use self::summary::string_arr_hash;
