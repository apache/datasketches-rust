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

//! Tuple sketch implementation.
//!
//! A Tuple sketch is an extension of the Theta sketch: in addition to the retained hash values it
//! keeps a user-defined summary associated with every retained key. The hash table mechanics
//! (theta screening, resize, rebuild to the capacity configured by `lg_k`) mirror the Theta sketch,
//! with the added requirement that colliding keys merge their summaries.
//!
//! [`TupleSketchBuilder::build`] uses `Default` and `AddAssign` for additive summaries.
//! Use [`TupleSketchBuilder::build_with`] to choose how to initialize and update each summary.
//! [`TupleUnionBuilder::build`] adds summaries for shared keys. [`TupleUnionBuilder::build_with`]
//! and [`TupleIntersection::new`] take a function that combines the incoming summary into the
//! existing one. Choose a combiner compatible with the input summaries. For example, merging
//! per-key maxima requires taking the maximum across sketches.
//!
//! Use [`Jaccard`](crate::jaccard_similarity::Jaccard) to compare key sets across Theta and Tuple sketches.
//!
//! # Cross-language hashing
//!
//! For cross-language use, apply the following input conventions:
//!
//! * Use `i64`/`u64` for 64-bit integers and [`sign_extend`](crate::hash::value::sign_extend) for
//!   narrower integers.
//! * Use [`canonical_float`](crate::hash::value::canonical_float) for floating-point values.
//! * Use [`raw_bytes`](crate::hash::value::raw_bytes) for UTF-8 strings and byte slices.
//!
//! These encodings apply to keys. Skip empty string and byte-slice keys before updating the sketch.
//!
//! # Examples
//!
//! ```
//! use datasketches::tuple::TupleSketchBuilder;
//!
//! let mut sketch = TupleSketchBuilder::default().build::<u64>().unwrap();
//! sketch.update("apple", 1_u64);
//! assert!(sketch.estimate() >= 1.0);
//! ```

mod a_not_b;
mod hash_table;
mod intersection;
mod serialization;
mod sketch;
mod union;

pub use self::a_not_b::TupleANotB;
pub use self::hash_table::TupleEntry;
pub use self::intersection::TupleIntersection;
pub use self::sketch::CompactTupleSketch;
pub use self::sketch::TupleSketch;
pub use self::sketch::TupleSketchBuilder;
pub use self::sketch::TupleSketchView;
pub use self::union::TupleUnion;
pub use self::union::TupleUnionBuilder;
#[doc(no_inline)]
pub use crate::jaccard_similarity::Jaccard as TupleJaccardSimilarity;
