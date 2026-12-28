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

//! HLL wire-format constants. Preamble lengths ending in `PREINTS` count 32-bit words; those ending
//! in `PREAMBLE_SIZE` count bytes.

use crate::codec::BytesWriter;
use crate::codec::family::Family;
use crate::error::Error;
use crate::hll::HllType;
use crate::hll::estimator::Estimator;

pub const SERIAL_VERSION: u8 = 1;

pub const EMPTY_FLAG_MASK: u8 = 4;
/// Flag indicating compact serialization format.
///
/// Coupon lists, coupon hash sets, and HLL4 auxiliary exceptions omit empty slots in compact
/// images; HLL6 and HLL8 register arrays have the same layout in both forms, and serialized
/// sketches set this flag consistently across all modes and target types.
pub const COMPACT_FLAG_MASK: u8 = 8;
/// Flag indicating that HIP history is unavailable and composite estimation is required.
pub const OUT_OF_ORDER_FLAG_MASK: u8 = 16;
/// Flag indicating that the stored KxQ sums, `cur_min`, and `num_at_cur_min` are out of date.
///
/// datasketches-java sets it in the image of a union that lives in a `MemorySegment`. Such a union
/// is always HLL8, so like datasketches-java and datasketches-cpp, this crate ignores the flag for
/// other target types. This crate never writes it.
pub const REBUILD_FLAG_MASK: u8 = 32;

pub const LIST_PREINTS: u8 = 2;
pub const HASH_SET_PREINTS: u8 = 3;
pub const HLL_PREINTS: u8 = 10;

pub const LIST_PREAMBLE_SIZE: usize = 8;
pub const SET_PREAMBLE_SIZE: usize = 12;
pub const HLL_PREAMBLE_SIZE: usize = 40;

#[inline]
pub fn extract_cur_mode(mode_byte: u8) -> u8 {
    mode_byte & 0x3
}

#[inline]
pub fn extract_tgt_hll_type(mode_byte: u8) -> u8 {
    (mode_byte >> 2) & 0x3
}

/// The mode byte stores `CUR_MODE_*` in bits 0–1 and `TGT_HLL*` in bits 2–3.
#[inline]
pub fn encode_mode_byte(cur_mode: u8, hll_type: HllType) -> u8 {
    let tgt_type = match hll_type {
        HllType::Hll4 => TGT_HLL4,
        HllType::Hll6 => TGT_HLL6,
        HllType::Hll8 => TGT_HLL8,
    };
    (cur_mode & 0x3) | ((tgt_type & 0x3) << 2)
}

pub const CUR_MODE_LIST: u8 = 0;

pub const CUR_MODE_SET: u8 = 1;

pub const CUR_MODE_HLL: u8 = 2;

pub const TGT_HLL4: u8 = 0;

pub const TGT_HLL6: u8 = 1;

pub const TGT_HLL8: u8 = 2;

pub const COUPON_SIZE_BYTES: usize = 4;

/// Checks the stored count of an HLL6 or HLL8 image against its number of zero registers.
///
/// Older Java and C++ unions stored the actual minimum. Registers only increase, so a positive
/// minimum rules out zeros even if its count is stale.
pub fn ensure_zero_count(cur_min: u8, num_at_cur_min: u32, num_zeros: u32) -> Result<(), Error> {
    let expected = if cur_min == 0 { num_at_cur_min } else { 0 };
    if num_zeros != expected {
        return Err(Error::deserial(format!(
            "HLL header implies {expected} zero registers, found {num_zeros}"
        )));
    }
    Ok(())
}

pub fn write_hll_preamble(
    bytes: &mut BytesWriter,
    lg_config_k: u8,
    hll_type: HllType,
    cur_min: u8,
    num_at_cur_min: u32,
    aux_count: u32,
    estimator: &Estimator,
) {
    bytes.write_u8(HLL_PREINTS);
    bytes.write_u8(SERIAL_VERSION);
    bytes.write_u8(Family::HLL.id);
    bytes.write_u8(lg_config_k);
    bytes.write_u8(0); // unused in HLL6/HLL8 and compact HLL4

    let mut flags = COMPACT_FLAG_MASK;
    if estimator.uses_composite_estimate() {
        flags |= OUT_OF_ORDER_FLAG_MASK;
    }
    bytes.write_u8(flags);
    bytes.write_u8(cur_min);
    bytes.write_u8(encode_mode_byte(CUR_MODE_HLL, hll_type));

    bytes.write_f64_le(estimator.hip_accum());
    bytes.write_f64_le(estimator.kxq0());
    bytes.write_f64_le(estimator.kxq1());

    bytes.write_u32_le(num_at_cur_min);
    bytes.write_u32_le(aux_count);
}
