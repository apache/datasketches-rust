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

//! Variance-optimal weighted sampling for subset sum estimation.
//!
//! [`VarOptSketch`] retains up to `k` items from a weighted stream.
//! It keeps heavy items at their original weights.
//! Each lighter item's chance of selection is proportional to its weight.
//! The selected light items share the total weight of all light items equally.
//!
//! [`VarOptSketch::estimate_subset_sum`] estimates the total weight of items matching a predicate.
//! The estimate is unbiased even when the sketch retains only some of the matching items.
//!
//! [`VarOptUnion`] combines sketches from independent streams, even if their capacities differ.
//! A sampled input can reduce the result's capacity below the union's maximum.
//!
//! # Examples
//!
//! ```
//! use datasketches::varopt::VarOptSketch;
//! use datasketches::varopt::VarOptUnion;
//!
//! let mut east = VarOptSketch::new(2)?;
//! east.update_with_weight("books", 100.0)?;
//! east.update("music");
//! east.update("games");
//!
//! let mut west = VarOptSketch::new(4)?;
//! west.update_with_weight("books", 20.0)?;
//!
//! let mut union = VarOptUnion::new(4)?;
//! union.merge(&east);
//! union.merge(&west);
//! let sample = union.to_sketch();
//! assert_eq!(sample.num_inputs_seen(), 4);
//! assert_eq!(
//!     sample.estimate_subset_sum(|item| *item == "books").estimate,
//!     120.0
//! );
//! # Ok::<(), datasketches::error::Error>(())
//! ```

mod item;
mod serialization;
mod sketch;
mod union;
mod weight;

pub use self::item::VarOptItem;
pub use self::sketch::VarOptSketch;
pub use self::sketch::VarOptSubsetEstimate;
pub use self::union::VarOptUnion;
