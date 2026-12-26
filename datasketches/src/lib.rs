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

//! # Apache® DataSketches™ Core Rust Library Component
//!
//! This crate provides compact, mergeable summaries for answering queries over large data streams.
//!
//! ## Enabling sketches
//!
//! Sketch implementations are opt-in Cargo features; this crate enables none by default. Enable
//! only the algorithms an application uses:
//!
//! ```text
//! cargo add datasketches --features hll,theta
//! ```
//!
//! Each feature exposes a same-named module. For example, `hll` exposes `datasketches::hll` and
//! `tdigest` exposes `datasketches::tdigest`.
//!
//! ## Choosing a sketch
//!
//! * Use `bloom` for incremental probabilistic membership queries or `xor` for immutable sets.
//! * Use `countmin` for point-frequency estimates and `frequencies` for discovering heavy hitters.
//! * Use `density` for streaming kernel density estimation and coreset construction over
//!   multidimensional numeric vectors.
//! * Use `hll` for fast distinct counts, `cpc` for compact serialized distinct counts, or `theta`
//!   when set operations are required.
//! * For quantiles and ranks, choose a sketch by its accuracy across the distribution.
//!   * `ddsketch` bounds relative value error across wide dynamic ranges.
//!   * `kll` and `quantiles` (Classic Quantiles) both provide uniform rank accuracy.
//!
//!     Choose Classic Quantiles when you need to read or write the Classic Quantiles format.
//!   * `req` targets configurable high- or low-rank accuracy.
//!   * `tdigest` emphasizes the tails.
//!   * `uddsketch` bounds relative value error reproducibly via uniform bucket collapsing.
//! * Use `aod` when retained Theta keys need fixed-size `f32` or `f64` vector summaries (known as
//!   `ArrayOfDoubles` in other DataSketches implementations when using `f64`), `tuple` for
//!   application-defined summaries and merge functions, or `aos` when retained keys carry
//!   variable-size arrays of UTF-8 strings.
//!
//! See each module's documentation for accuracy, memory, serialization, and update examples.
//!
//! ## Cross-language hashing
//!
//! Compatible serialization does not by itself make ordinary Rust [`Hash`](std::hash::Hash)
//! input compatible across languages. Rust strings and slices include type-specific framing,
//! and short integers require different widening rules for different sketch families. When
//! sketches must represent the same updates across languages, use the wrappers in [`hash::value`]:
//!
//! * `raw_bytes` for byte and string contents;
//! * `canonical_float` for floating-point values;
//! * `sign_extend` for short integers used with HLL, CPC, Theta, Tuple, and ArrayOfNumbers;
//! * `natural_extend` for short integers used with Bloom filters and Count-Min sketches.
//!
//! When interoperating with an implementation that skips empty strings, check for empty input
//! before updating here as well.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![deny(missing_docs)]

// See https://github.com/apache/datasketches-rust/issues/28 for more information.
#[cfg(target_endian = "big")]
compile_error!("datasketches does not support big-endian targets");

// sketches modules
#[cfg(feature = "bloom")]
pub mod bloom;
#[cfg(feature = "countmin")]
pub mod countmin;
#[cfg(feature = "cpc")]
pub mod cpc;
#[cfg(feature = "ddsketch")]
pub mod ddsketch;
#[cfg(feature = "density")]
pub mod density;
#[cfg(feature = "frequencies")]
pub mod frequencies;
#[cfg(feature = "hll")]
pub mod hll;
#[cfg(feature = "kll")]
pub mod kll;
#[cfg(feature = "quantiles")]
pub mod quantiles;
#[cfg(feature = "req")]
pub mod req;
#[cfg(feature = "tdigest")]
pub mod tdigest;
#[cfg(any(feature = "aod", feature = "theta", feature = "tuple"))]
mod thetafamily;
#[cfg(feature = "aod")]
pub use self::thetafamily::aod;
#[cfg(feature = "aos")]
pub use self::thetafamily::aos;
#[cfg(any(feature = "theta", feature = "tuple"))]
pub use self::thetafamily::jaccard_similarity;
#[cfg(feature = "theta")]
pub use self::thetafamily::theta;
#[cfg(feature = "tuple")]
pub use self::thetafamily::tuple;
#[cfg(feature = "uddsketch")]
pub mod uddsketch;

#[cfg(feature = "xor")]
pub mod xor;

// common modules
pub mod codec;
pub mod common;
pub mod error;
pub mod hash;
