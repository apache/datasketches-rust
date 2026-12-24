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

use crate::codec::BytesReader;
use crate::codec::BytesWriter;
use crate::codec::assert::insufficient_data;
use crate::common::NumStdDev;
use crate::error::Error;
use crate::hll::Coupon;
use crate::hll::HllType;
use crate::hll::REGISTERS_PER_BLOCK;
use crate::hll::array8::Array8;
use crate::hll::aux_map::AuxMap;
use crate::hll::aux_map::lg_aux_arr_ints;
use crate::hll::estimator::EstimateState;
use crate::hll::estimator::Estimator;
use crate::hll::serialization::COUPON_SIZE_BYTES;
use crate::hll::serialization::HLL_PREAMBLE_SIZE;
use crate::hll::serialization::write_hll_preamble;

pub const AUX_TOKEN: u8 = 15;

#[derive(Clone, Copy)]
pub enum AuxFormat {
    Compact,
    Updatable { lg_arr: u8 },
}

impl AuxFormat {
    pub fn from_header(compact: bool, lg_arr: u8) -> Self {
        if compact {
            Self::Compact
        } else {
            Self::Updatable { lg_arr }
        }
    }
}

/// Registers stored as four-bit offsets from their current minimum.
#[derive(Debug, Clone)]
pub struct Array4 {
    lg_config_k: u8,
    /// Even slots occupy the low nibble; odd slots occupy the high nibble.
    bytes: Box<[u8]>,
    cur_min: u8,
    /// When this reaches zero, the offset must increase until it reaches the new minimum.
    num_at_cur_min: u32,
    /// Every `AUX_TOKEN` nibble has an entry here containing the absolute register value.
    aux_map: Option<AuxMap>,
    estimator: Estimator,
}

impl Array4 {
    pub fn new(lg_config_k: u8) -> Self {
        let num_bytes = 1 << (lg_config_k - 1);
        let num_at_cur_min = 1 << lg_config_k;
        Self {
            lg_config_k,
            bytes: vec![0u8; num_bytes].into_boxed_slice(),
            cur_min: 0,
            num_at_cur_min,
            aux_map: None,
            estimator: Estimator::new(lg_config_k),
        }
    }

    pub fn from_array8(src: &Array8, lg_config_k: u8) -> Self {
        let cur_min = src.values().iter().copied().min().unwrap_or(0);
        let mut bytes = vec![0u8; 1 << (lg_config_k - 1)].into_boxed_slice();
        let mut num_at_cur_min = 0;
        let mut aux_map = None;
        let mut encode = |slot, value: u8| {
            let delta = value - cur_min;
            num_at_cur_min += u32::from(delta == 0);
            if delta >= AUX_TOKEN {
                aux_map
                    .get_or_insert_with(|| AuxMap::new(lg_config_k))
                    .insert(slot, value);
                AUX_TOKEN
            } else {
                delta
            }
        };
        for (i, pair) in src.values().chunks_exact(2).enumerate() {
            let slot = (2 * i) as u32;
            let lo = encode(slot, pair[0]);
            let hi = encode(slot + 1, pair[1]);
            bytes[i] = lo | (hi << 4);
        }
        Self {
            lg_config_k,
            bytes,
            cur_min,
            num_at_cur_min,
            aux_map,
            estimator: src.estimation_parts().1.clone(),
        }
    }

    pub fn to_array8(&self) -> Array8 {
        let mut bytes = vec![0u8; 1 << self.lg_config_k].into_boxed_slice();
        let decode = |slot, raw| {
            if raw < AUX_TOKEN {
                self.cur_min + raw
            } else {
                self.aux_map
                    .as_ref()
                    .and_then(|map| map.get(slot))
                    .unwrap_or(self.cur_min)
            }
        };
        for (i, &byte) in self.bytes.iter().enumerate() {
            let slot = (2 * i) as u32;
            bytes[2 * i] = decode(slot, byte & 15);
            bytes[2 * i + 1] = decode(slot + 1, byte >> 4);
        }
        let num_zeros = if self.cur_min == 0 {
            self.num_at_cur_min
        } else {
            0
        };
        Array8::from_parts(self.lg_config_k, bytes, num_zeros, self.estimator.clone())
    }

    #[inline]
    fn get_raw(&self, slot: u32) -> u8 {
        debug_assert!(slot >> 1 < self.bytes.len() as u32);

        let byte = self.bytes[(slot >> 1) as usize];
        if slot & 1 == 0 { byte & 15 } else { byte >> 4 }
    }

    pub fn get(&self, slot: u32) -> u8 {
        let raw = self.get_raw(slot);

        if raw < AUX_TOKEN {
            self.cur_min + raw
        } else {
            self.aux_map
                .as_ref()
                .and_then(|map| map.get(slot))
                .unwrap_or(self.cur_min)
        }
    }

    pub fn num_registers(&self) -> usize {
        1 << self.lg_config_k
    }

    pub fn estimate_state(&self) -> EstimateState {
        self.estimator.estimate_state()
    }

    #[inline]
    fn put_raw(&mut self, slot: u32, value: u8) {
        debug_assert!(value <= AUX_TOKEN);
        debug_assert!(slot >> 1 < self.bytes.len() as u32);

        let byte_idx = (slot >> 1) as usize;
        let old_byte = self.bytes[byte_idx];
        self.bytes[byte_idx] = if slot & 1 == 0 {
            (old_byte & 0xF0) | (value & 0x0F)
        } else {
            (old_byte & 0x0F) | (value << 4)
        };
    }

    pub fn update(&mut self, coupon: Coupon) {
        let mask = (1 << self.lg_config_k) - 1;
        self.update_register(coupon.slot() & mask, coupon.value());
    }

    pub fn update_coupons(&mut self, coupons: impl Iterator<Item = Coupon>) {
        let mask = (1 << self.lg_config_k) - 1;
        for coupon in coupons {
            self.update_register(coupon.slot() & mask, coupon.value());
        }
    }

    #[inline]
    fn update_register(&mut self, slot: u32, new_value: u8) {
        if new_value <= self.cur_min {
            return;
        }

        let raw_stored = self.get_raw(slot);
        let lower_bound = raw_stored + self.cur_min;

        if new_value <= lower_bound {
            return;
        }

        self.raise_register(slot, new_value, raw_stored, lower_bound);
    }

    // Kept out of line so the early returns in `update_register` inline without a stack frame.
    #[inline(never)]
    fn raise_register(&mut self, slot: u32, new_value: u8, raw_stored: u8, lower_bound: u8) {
        let old_value = if raw_stored < AUX_TOKEN {
            lower_bound
        } else {
            self.aux_map
                .as_ref()
                .expect("aux_map should be initialized since stored value is AUX_TOKEN")
                .get(slot)
                .expect("slot should be in aux_map since associated value is AUX_TOKEN")
        };

        if new_value <= old_value {
            return;
        }

        self.estimator
            .update(self.lg_config_k, old_value, new_value);

        let shifted_new = new_value - self.cur_min;

        match (raw_stored, shifted_new) {
            (AUX_TOKEN, shifted) if shifted >= AUX_TOKEN => {
                self.aux_map
                    .as_mut()
                    .expect("aux_map should be initialized since stored value is AUX_TOKEN")
                    .replace(slot, new_value);
            }
            // Registers only increase here; an exception cannot disappear until cur_min changes.
            (AUX_TOKEN, _) => {
                unreachable!("AUX_TOKEN present with non-exception new value");
            }
            (_, shifted) if shifted >= AUX_TOKEN => {
                self.put_raw(slot, AUX_TOKEN);
                let aux = self
                    .aux_map
                    .get_or_insert_with(|| AuxMap::new(self.lg_config_k));
                aux.insert(slot, new_value);
            }
            _ => {
                self.put_raw(slot, shifted_new);
            }
        }

        if old_value == self.cur_min {
            self.num_at_cur_min -= 1;
            while self.num_at_cur_min == 0 {
                self.shift_to_bigger_cur_min();
            }
        }
    }

    /// Requires no registers at `cur_min`. Raising the offset makes some auxiliary values
    /// fit in the nibbles again; the logical register values must stay unchanged.
    fn shift_to_bigger_cur_min(&mut self) {
        let new_cur_min = self.cur_min + 1;
        let k = 1 << self.lg_config_k;
        let mut num_at_new = 0;

        for slot in 0..k {
            let raw = self.get_raw(slot);
            debug_assert_ne!(raw, 0, "value cannot be 0 when shifting cur_min");
            if raw < AUX_TOKEN {
                let decremented = raw - 1;
                self.put_raw(slot, decremented);
                if decremented == 0 {
                    num_at_new += 1;
                }
            }
        }

        // Rebuild aux map: some exceptions may no longer be exceptions
        if let Some(old_aux) = self.aux_map.take() {
            let mut new_aux = None;

            for (slot, old_actual_val) in old_aux.into_iter() {
                debug_assert_eq!(
                    self.get_raw(slot),
                    AUX_TOKEN,
                    "AuxMap contains slot != AUX_TOKEN"
                );

                let new_shifted = old_actual_val - new_cur_min;

                if new_shifted < AUX_TOKEN {
                    self.put_raw(slot, new_shifted);
                } else {
                    let aux = new_aux.get_or_insert_with(|| AuxMap::new(self.lg_config_k));
                    aux.insert(slot, old_actual_val);
                }
            }
            self.aux_map = new_aux;
        }

        self.cur_min = new_cur_min;
        self.num_at_cur_min = num_at_new;
    }

    pub fn estimate(&self) -> f64 {
        self.estimator
            .estimate(self.lg_config_k, self.cur_min, self.num_at_cur_min)
    }

    pub fn composite_estimate(&self) -> f64 {
        self.estimator
            .composite_estimate(self.lg_config_k, self.cur_min, self.num_at_cur_min)
    }

    pub fn upper_bound(&self, num_std_dev: NumStdDev) -> f64 {
        self.estimator.upper_bound(
            self.lg_config_k,
            self.cur_min,
            self.num_at_cur_min,
            num_std_dev,
        )
    }

    pub fn lower_bound(&self, num_std_dev: NumStdDev) -> f64 {
        self.estimator.lower_bound(
            self.lg_config_k,
            self.cur_min,
            self.num_at_cur_min,
            num_std_dev,
        )
    }

    pub fn restore_estimate_state(&mut self, state: EstimateState) {
        self.estimator.restore_estimate_state(state);
    }

    pub fn is_empty(&self) -> bool {
        self.num_at_cur_min == (1 << self.lg_config_k) && self.cur_min == 0
    }

    pub fn deserialize(
        cursor: &mut BytesReader<'_>,
        cur_min: u8,
        lg_config_k: u8,
        aux_format: AuxFormat,
        ooo: bool,
    ) -> Result<Self, Error> {
        let k = 1usize << lg_config_k;
        let num_bytes = 1usize << (lg_config_k - 1);

        let hip_accum = cursor
            .read_f64_le()
            .map_err(insufficient_data("hip_accum"))?;
        let kxq0 = cursor.read_f64_le().map_err(insufficient_data("kxq0"))?;
        let kxq1 = cursor.read_f64_le().map_err(insufficient_data("kxq1"))?;

        let num_at_cur_min = cursor
            .read_u32_le()
            .map_err(insufficient_data("num_at_cur_min"))?;
        let aux_count = cursor
            .read_u32_le()
            .map_err(insufficient_data("aux_count"))?;
        if num_at_cur_min == 0 || num_at_cur_min as usize > k || aux_count as usize > k {
            return Err(Error::deserial("invalid HLL4 minimum or auxiliary count"));
        }
        let (aux_slots, compact) = match aux_format {
            AuxFormat::Compact => (aux_count as usize, true),
            AuxFormat::Updatable { lg_arr } => {
                let min_lg_arr = lg_aux_arr_ints(lg_config_k);
                let lg_arr = if lg_arr == 0 && aux_count == 0 {
                    min_lg_arr
                } else if (min_lg_arr..=lg_config_k + 1).contains(&lg_arr) {
                    lg_arr
                } else {
                    return Err(Error::deserial(format!("invalid HLL4 lg_arr: {lg_arr}")));
                };
                (1usize << lg_arr, false)
            }
        };
        let required_bytes = aux_slots
            .checked_mul(COUPON_SIZE_BYTES)
            .and_then(|aux_bytes| num_bytes.checked_add(aux_bytes))
            .ok_or_else(|| Error::deserial("HLL4 payload length overflows"))?;
        let payload = cursor
            .read_slice(required_bytes)
            .map_err(insufficient_data("HLL4 payload"))?;
        let (register_bytes, aux_bytes) = payload.split_at(num_bytes);
        let mut actual_num_at_cur_min = 0;
        let mut aux_nibble_count = 0;
        for block in register_bytes.chunks(REGISTERS_PER_BLOCK / 2) {
            let mut max_raw = 0;
            let mut zeros = 0u8;
            let mut tokens = 0u8;
            for &byte in block {
                for raw in [byte & 15, byte >> 4] {
                    zeros += u8::from(raw == 0);
                    tokens += u8::from(raw == AUX_TOKEN);
                    max_raw = max_raw.max(raw);
                }
            }
            if cur_min > 63 - max_raw {
                return Err(Error::deserial("HLL4 register value exceeds 63"));
            }
            actual_num_at_cur_min += u32::from(zeros);
            aux_nibble_count += u32::from(tokens);
        }
        if actual_num_at_cur_min != num_at_cur_min || aux_nibble_count != aux_count {
            return Err(Error::deserial("HLL4 counts disagree with registers"));
        }

        let mut array = Self {
            lg_config_k,
            bytes: register_bytes.into(),
            cur_min,
            num_at_cur_min,
            aux_map: None,
            estimator: Estimator::from_serialized(hip_accum, kxq0, kxq1, ooo),
        };
        if aux_count > 0 {
            let mut aux = AuxMap::new(lg_config_k);
            for chunk in aux_bytes.chunks_exact(COUPON_SIZE_BYTES) {
                let coupon = Coupon(u32::from_le_bytes(chunk.try_into().unwrap()));
                if coupon.is_empty() && !compact {
                    continue;
                }
                let slot = coupon.slot() & ((1 << lg_config_k) - 1);
                let value = coupon.value();
                if array.get_raw(slot) != AUX_TOKEN || value < cur_min + AUX_TOKEN {
                    return Err(Error::deserial(
                        "HLL4 auxiliary entry disagrees with register",
                    ));
                }
                if aux.get(slot).is_some() {
                    return Err(Error::deserial("duplicate HLL4 auxiliary entry"));
                }
                aux.insert(slot, value);
            }
            if aux.len() != aux_count as usize {
                return Err(Error::deserial("HLL4 auxiliary count disagrees with table"));
            }
            array.aux_map = Some(aux);
        } else if aux_bytes.iter().any(|&b| b != 0) {
            return Err(Error::deserial(
                "HLL4 empty auxiliary table contains a nonzero slot",
            ));
        }

        Ok(array)
    }

    /// Writes packed registers followed by compact auxiliary entries.
    pub fn serialize(&self, lg_config_k: u8) -> Vec<u8> {
        let num_bytes = 1 << (lg_config_k - 1);

        let aux_count = self.aux_map.as_ref().map_or(0, AuxMap::len) as u32;
        let total_size = HLL_PREAMBLE_SIZE + num_bytes + (aux_count as usize * COUPON_SIZE_BYTES);
        let mut bytes = BytesWriter::with_capacity(total_size);

        write_hll_preamble(
            &mut bytes,
            lg_config_k,
            HllType::Hll4,
            self.cur_min,
            self.num_at_cur_min,
            aux_count,
            &self.estimator,
        );

        bytes.write_slice(&self.bytes);

        if let Some(aux) = &self.aux_map {
            for (slot, value) in aux.iter() {
                bytes.write_u32_le(Coupon::pack(slot, value).raw());
            }
        }

        bytes.into_bytes()
    }

    /// Returns an estimate of memory usage in bytes.
    pub fn estimated_size(&self) -> usize {
        self.bytes.len()
            + self
                .aux_map
                .as_ref()
                .map(|a| a.estimated_size())
                .unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_get_set_raw() {
        let mut data = Array4::new(4); // 16 buckets

        // Test even slot (low nibble)
        data.put_raw(0, 5);
        assert_eq!(data.get_raw(0), 5);

        // Test odd slot (high nibble)
        data.put_raw(1, 7);
        assert_eq!(data.get_raw(0), 5);
        assert_eq!(data.get_raw(1), 7);

        data.put_raw(2, 15);
        data.put_raw(3, 3);
        assert_eq!(data.get_raw(2), 15);
        assert_eq!(data.get_raw(3), 3);
    }
}
