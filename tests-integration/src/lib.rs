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

//! Shared support for end-to-end integration tests.

mod hll;

pub use self::hll::HLL_TYPES;
pub use self::hll::assert_hll_sketches_eq;

/// A seed whose 16-bit seed hash is the reserved zero value.
pub const ZERO_HASH_SEED: u64 = 50_541;

/// The Theta-family theta value that represents exact (non-sampled) mode.
pub const MAX_THETA: u64 = i64::MAX as u64;
