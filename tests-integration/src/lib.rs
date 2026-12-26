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

use std::cmp::Ordering;

use datasketches::aod::ArrayOfNumbersEntry;
use datasketches::aos::ArrayOfStringsEntry;
use datasketches::bloom::BloomFilter;
use datasketches::codec::BytesReader;
use datasketches::codec::BytesWriter;
use datasketches::codec::Value;
use datasketches::common::NonNanFloat;
use datasketches::countmin::CountMinSketch;
use datasketches::countmin::CountMinValue;
use datasketches::error::Error;

pub use self::hll::HLL_TYPES;
pub use self::hll::assert_hll_sketches_eq;

/// A seed whose 16-bit seed hash is the reserved zero value.
pub const ZERO_HASH_SEED: u64 = 50_541;

/// The Theta-family theta value that represents exact (non-sampled) mode.
pub const MAX_THETA: u64 = i64::MAX as u64;

pub const KLL_DEFAULT_K: u16 = 200;

pub fn aod_entries<'a>(
    entries: impl Iterator<Item = ArrayOfNumbersEntry<'a, f64>>,
) -> Vec<(u64, &'a [f64])> {
    let mut entries: Vec<_> = entries
        .map(|entry| (entry.hash(), entry.values()))
        .collect();
    entries.sort_unstable_by_key(|entry| entry.0);
    entries
}

pub fn aos_entries<'a>(
    entries: impl Iterator<Item = ArrayOfStringsEntry<'a>>,
) -> Vec<(u64, &'a [String])> {
    let mut entries: Vec<_> = entries
        .map(|entry| (entry.hash(), entry.summary().values()))
        .collect();
    entries.sort_unstable_by_key(|entry| entry.0);
    entries
}

pub fn bloom_snapshot(filter: &BloomFilter) -> (u64, u16, u64, u64, Vec<u8>) {
    (
        filter.capacity(),
        filter.num_hashes(),
        filter.seed(),
        filter.bits_used(),
        filter.serialize(),
    )
}

pub fn count_min_snapshot<T: CountMinValue>(
    sketch: &CountMinSketch<T>,
) -> (u8, u32, u64, T, Vec<u8>) {
    (
        sketch.num_hashes(),
        sketch.num_buckets(),
        sketch.seed(),
        sketch.total_weight(),
        sketch.serialize(),
    )
}

pub type ReqF32 = NonNanFloat<f32>;
pub type ReqF64 = NonNanFloat<f64>;

pub fn req_f32(value: f32) -> ReqF32 {
    ReqF32::new(value).unwrap()
}

pub fn req_f64(value: f64) -> ReqF64 {
    ReqF64::new(value).unwrap()
}

// Quantile fixtures order decimal strings numerically and may include leading spaces.
// Keep the original bytes for byte-for-byte round trips.
#[derive(Debug, Clone)]
pub struct NumericString(pub String);

impl NumericString {
    fn number(&self) -> u64 {
        self.0.trim_start().parse().unwrap()
    }
}

impl Ord for NumericString {
    fn cmp(&self, other: &Self) -> Ordering {
        self.number().cmp(&other.number())
    }
}

impl PartialEq for NumericString {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for NumericString {}

impl PartialOrd for NumericString {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Value for NumericString {
    fn encode(&self, writer: &mut BytesWriter) {
        self.0.encode(writer);
    }

    fn decode(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        String::decode(reader).map(Self)
    }
}
