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

//! Hashing support for sketches.

pub mod value;

#[cfg(any(
    feature = "aod",
    feature = "aos",
    feature = "countmin",
    feature = "cpc",
    feature = "frequencies",
    feature = "hll",
    feature = "theta",
    feature = "tuple",
))]
mod murmurhash;
#[cfg(any(
    feature = "aod",
    feature = "aos",
    feature = "countmin",
    feature = "cpc",
    feature = "frequencies",
    feature = "hll",
    feature = "theta",
    feature = "tuple",
))]
pub(crate) use self::murmurhash::*;

#[cfg(any(
    feature = "aos",
    feature = "bloom",
    feature = "countmin",
    feature = "xor"
))]
mod xxhash;
#[cfg(any(
    feature = "aos",
    feature = "bloom",
    feature = "countmin",
    feature = "xor"
))]
pub(crate) use self::xxhash::*;

#[cfg(any(
    feature = "aod",
    feature = "aos",
    feature = "countmin",
    feature = "cpc",
    feature = "theta",
    feature = "tuple",
))]
mod seed;
#[cfg(any(
    feature = "aod",
    feature = "aos",
    feature = "countmin",
    feature = "cpc",
    feature = "theta",
    feature = "tuple",
))]
pub(crate) use self::seed::*;

/// The seed 9001 used in the sketch update methods is a prime number that was chosen very early on
/// in experimental testing.
///
/// Choosing a seed is somewhat arbitrary, and the author cannot prove that this particular seed is
/// somehow superior to other seeds. There was some early Internet discussion that a seed of 0 did
/// not produce as clean avalanche diagrams as non-zero seeds, but this may have been more related
/// to the MurmurHash2 release, which did have some issues. As far as the author can determine,
/// MurmurHash3 does not have these problems.
///
/// In order to perform set operations on two sketches it is critical that the same hash function
/// and seed are identical for both sketches, otherwise the assumed 1:1 relationship between the
/// original source key value and the hashed bit string would be violated. Once you have developed a
/// history of stored sketches you are stuck with it.
#[cfg(any(
    feature = "aod",
    feature = "aos",
    feature = "bloom",
    feature = "countmin",
    feature = "cpc",
    feature = "frequencies",
    feature = "hll",
    feature = "theta",
    feature = "tuple",
))]
pub(crate) const DEFAULT_UPDATE_SEED: u64 = 9001;

#[cfg(any(
    feature = "aod",
    feature = "aos",
    feature = "bloom",
    feature = "countmin",
    feature = "cpc",
    feature = "frequencies",
    feature = "hll",
    feature = "theta",
    feature = "tuple",
    feature = "xor",
))]
#[inline(always)]
fn read_u32_le(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(bytes.try_into().expect("four-byte hash input"))
}

#[cfg(any(
    feature = "aod",
    feature = "aos",
    feature = "bloom",
    feature = "countmin",
    feature = "cpc",
    feature = "frequencies",
    feature = "hll",
    feature = "theta",
    feature = "tuple",
    feature = "xor",
))]
#[inline(always)]
fn read_u64_le(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes.try_into().expect("eight-byte hash input"))
}

#[cfg(any(
    feature = "aod",
    feature = "aos",
    feature = "bloom",
    feature = "countmin",
    feature = "cpc",
    feature = "frequencies",
    feature = "hll",
    feature = "theta",
    feature = "tuple",
    feature = "xor",
))]
#[inline(always)]
fn read_u128_le_partial(bytes: &[u8]) -> u128 {
    debug_assert!(bytes.len() <= 16);
    if bytes.len() > 8 {
        let low = u128::from(read_u64_le(&bytes[..8]));
        let high = u128::from(read_u64_le_partial(&bytes[8..]));
        low | (high << 64)
    } else {
        u128::from(read_u64_le_partial(bytes))
    }
}

#[cfg(any(
    feature = "aod",
    feature = "aos",
    feature = "bloom",
    feature = "countmin",
    feature = "cpc",
    feature = "frequencies",
    feature = "hll",
    feature = "theta",
    feature = "tuple",
    feature = "xor",
))]
#[inline(always)]
fn read_u64_le_partial(bytes: &[u8]) -> u64 {
    let len = bytes.len();
    debug_assert!(len <= 8);
    // Overlapping endpoint loads avoid both a byte loop and copying the tail onto the stack.
    if len == 8 {
        read_u64_le(bytes)
    } else if len >= 4 {
        let low = u64::from(read_u32_le(&bytes[..4]));
        let high = u64::from(read_u32_le(&bytes[len - 4..]));
        low | (high << ((len - 4) * 8))
    } else if len >= 2 {
        let low = u64::from(u16::from_le_bytes([bytes[0], bytes[1]]));
        let high = u64::from(u16::from_le_bytes([bytes[len - 2], bytes[len - 1]]));
        low | (high << ((len - 2) * 8))
    } else {
        bytes.first().map_or(0, |&byte| u64::from(byte))
    }
}
