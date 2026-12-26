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

use datasketches::hll::HllSketch;
use datasketches::hll::HllType;

pub const HLL_TYPES: [HllType; 3] = [HllType::Hll4, HllType::Hll6, HllType::Hll8];

fn canonical_hll_bytes(sketch: &HllSketch) -> Vec<u8> {
    let mut bytes = sketch.serialize();
    bytes[4] = 0; // lg_arr depends on table history / compact vs updatable form
    let trailing_offset = match bytes[7] & 0x3 {
        // Set mode stores open-addressing coupons after the 12-byte preamble.
        1 => Some(12),
        // HLL4 stores auxiliary exception coupons after the 40-byte preamble and 4-bit nibbles.
        2 if sketch.target_type() == HllType::Hll4 => {
            Some(40 + (1usize << (sketch.lg_config_k() - 1)))
        }
        _ => None,
    };
    if let Some(offset) = trailing_offset {
        let mut coupons: Vec<u32> = bytes[offset..]
            .chunks_exact(4)
            .map(|chunk| u32::from_le_bytes(chunk.try_into().unwrap()))
            .collect();
        coupons.sort_unstable();
        for (dst, coupon) in bytes[offset..].chunks_exact_mut(4).zip(coupons) {
            dst.copy_from_slice(&coupon.to_le_bytes());
        }
    }
    bytes
}

#[track_caller]
pub fn assert_hll_sketches_eq(actual: &HllSketch, expected: &HllSketch, context: &str) {
    assert_eq!(actual.lg_config_k(), expected.lg_config_k(), "{context}");
    assert_eq!(actual.target_type(), expected.target_type(), "{context}");
    assert_eq!(actual.is_empty(), expected.is_empty(), "{context}");
    assert_eq!(
        canonical_hll_bytes(actual),
        canonical_hll_bytes(expected),
        "{context}"
    );
}
