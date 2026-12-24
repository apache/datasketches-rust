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

use std::sync::OnceLock;

use crate::codec::BytesReader;
use crate::codec::BytesWriter;
use crate::codec::assert::insufficient_data;
use crate::common::NumStdDev;
use crate::error::Error;
use crate::hll::Coupon;
use crate::hll::HllType;
use crate::hll::array4::AUX_TOKEN;
use crate::hll::array6::num_bytes_for_k;
use crate::hll::estimator::EstimateState;
use crate::hll::estimator::Estimator;
use crate::hll::serialization::COUPON_SIZE_BYTES;
use crate::hll::serialization::HLL_PREAMBLE_SIZE;
use crate::hll::serialization::write_hll_preamble;

/// Registers stored one per byte.
#[derive(Debug, Clone)]
pub struct Array8 {
    lg_config_k: u8,
    bytes: Box<[u8]>,
    /// Absent estimation data means a bulk merge invalidated HIP and the register-derived fields.
    /// Shared queries initialize it once; exclusive updates can maintain or invalidate it.
    estimation: OnceLock<Estimation>,
}

/// Zero-register count and estimator used for cardinality queries.
#[derive(Debug, Clone)]
struct Estimation {
    num_zeros: u32,
    estimator: Estimator,
}

impl Array8 {
    pub fn new(lg_config_k: u8) -> Self {
        let k = 1 << lg_config_k;

        Self {
            lg_config_k,
            bytes: vec![0u8; k as usize].into_boxed_slice(),
            estimation: OnceLock::from(Estimation {
                num_zeros: k,
                estimator: Estimator::new(lg_config_k),
            }),
        }
    }

    pub fn from_parts(
        lg_config_k: u8,
        bytes: Box<[u8]>,
        num_zeros: u32,
        estimator: Estimator,
    ) -> Self {
        Self {
            lg_config_k,
            bytes,
            estimation: OnceLock::from(Estimation {
                num_zeros,
                estimator,
            }),
        }
    }

    pub fn estimation_parts(&self) -> (u32, &Estimator) {
        let est = self.estimation();
        (est.num_zeros, &est.estimator)
    }

    #[inline]
    pub fn get(&self, slot: u32) -> u8 {
        self.bytes[slot as usize]
    }

    #[inline]
    fn put(&mut self, slot: u32, value: u8) {
        self.bytes[slot as usize] = value;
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
        let old_value = self.get(slot);

        if new_value > old_value {
            if let Some(estimation) = self.estimation.get_mut() {
                estimation
                    .estimator
                    .update(self.lg_config_k, old_value, new_value);
                if old_value == 0 {
                    estimation.num_zeros -= 1;
                }
            }
            self.put(slot, new_value);
        }
    }

    pub fn estimate(&self) -> f64 {
        let Estimation {
            num_zeros,
            estimator,
        } = self.estimation();
        // Array8 doesn't use cur_min (always 0), so num_at_cur_min = num_zeros
        estimator.estimate(self.lg_config_k, 0, *num_zeros)
    }

    pub fn composite_estimate(&self) -> f64 {
        let Estimation {
            num_zeros,
            estimator,
        } = self.estimation();
        estimator.composite_estimate(self.lg_config_k, 0, *num_zeros)
    }

    pub fn upper_bound(&self, num_std_dev: NumStdDev) -> f64 {
        let Estimation {
            num_zeros,
            estimator,
        } = self.estimation();
        estimator.upper_bound(self.lg_config_k, 0, *num_zeros, num_std_dev)
    }

    pub fn lower_bound(&self, num_std_dev: NumStdDev) -> f64 {
        let Estimation {
            num_zeros,
            estimator,
        } = self.estimation();
        estimator.lower_bound(self.lg_config_k, 0, *num_zeros, num_std_dev)
    }

    pub fn is_empty(&self) -> bool {
        if let Some(estimation) = self.estimation.get() {
            return estimation.num_zeros == (1 << self.lg_config_k);
        }
        // Union checks emptiness between merges. A nonzero register answers that without
        // rebuilding all estimator fields and defeating deferred reconstruction.
        self.bytes.iter().all(|&value| value == 0)
    }

    pub fn values(&self) -> &[u8] {
        &self.bytes
    }

    pub fn num_registers(&self) -> usize {
        1 << self.lg_config_k
    }

    pub fn estimate_state(&self) -> EstimateState {
        self.estimation
            .get()
            .map_or(EstimateState::Composite, |estimation| {
                estimation.estimator.estimate_state()
            })
    }

    pub fn restore_estimate_state(&mut self, state: EstimateState) {
        if let Some(estimation) = self.estimation.get_mut() {
            estimation.estimator.restore_estimate_state(state);
        } else if let EstimateState::Hip(_) = state {
            let mut estimation = self.rebuild_estimation();
            estimation.estimator.restore_estimate_state(state);
            self.estimation = OnceLock::from(estimation);
        }
    }

    /// Bypasses estimator updates. Call `invalidate_estimator` after all writes.
    pub fn set_register(&mut self, slot: usize, value: u8) {
        self.bytes[slot] = value;
    }

    /// Invalidates HIP and defers rebuilding register-derived fields until a query needs them.
    pub fn invalidate_estimator(&mut self) {
        self.estimation.take();
    }

    /// Merges registers and invalidates HIP because their update order is unavailable.
    pub fn merge_array_same_lgk(&mut self, src: &[u8]) {
        assert_eq!(
            src.len(),
            self.bytes.len(),
            "Source and destination must have same lg_k"
        );

        for (dst, &value) in self.bytes.iter_mut().zip(src) {
            *dst = (*dst).max(value);
        }

        self.invalidate_estimator();
    }

    /// Register values come from a separate hash word, so folding slot indices needs no
    /// adjustment to the values. Merging independent histories invalidates HIP.
    pub fn merge_array_with_downsample(&mut self, src: &[u8], src_lg_k: u8) {
        assert!(
            src_lg_k > self.lg_config_k,
            "Source lg_k must be greater than destination lg_k for downsampling"
        );
        assert_eq!(
            src.len(),
            1 << src_lg_k,
            "Source length must match 2^src_lg_k"
        );

        for block in src.chunks_exact(self.bytes.len()) {
            for (dst, &value) in self.bytes.iter_mut().zip(block) {
                *dst = (*dst).max(value);
            }
        }

        self.invalidate_estimator();
    }

    fn estimation(&self) -> &Estimation {
        self.estimation.get_or_init(|| self.rebuild_estimation())
    }

    fn rebuild_estimation(&self) -> Estimation {
        const LANES: usize = 8;

        // Every term is a power of two and `k <= 2^21`, so both sums are exact in `f64` and do not
        // depend on the order of addition.
        let mut num_zeros = 0u32;
        let mut lanes = [0.0f64; LANES];
        let mut kxq0_sum = 0.0;
        let mut kxq1_sum = 0.0;
        for block in self.bytes.chunks(128) {
            num_zeros += u32::from(block.iter().map(|&value| u8::from(value == 0)).sum::<u8>());
            if block.iter().fold(0, |acc, &value| acc | value) < 32 {
                for values in block.chunks_exact(LANES) {
                    for (lane, &value) in lanes.iter_mut().zip(values) {
                        *lane += inverse_power_of_two(value);
                    }
                }
            } else {
                for &value in block {
                    if value < 32 {
                        kxq0_sum += inverse_power_of_two(value);
                    } else {
                        kxq1_sum += inverse_power_of_two(value);
                    }
                }
            }
        }
        kxq0_sum += lanes.iter().sum::<f64>();

        let mut estimator = Estimator::new(self.lg_config_k);
        estimator.restore_kxq(kxq0_sum, kxq1_sum);
        estimator.invalidate_hip();
        Estimation {
            num_zeros,
            estimator,
        }
    }

    pub fn deserialize_registers(
        cursor: &mut BytesReader<'_>,
        lg_config_k: u8,
        ooo: bool,
    ) -> Result<Self, Error> {
        let k = 1usize << lg_config_k;

        let hip_accum = cursor
            .read_f64_le()
            .map_err(insufficient_data("hip_accum"))?;
        let kxq0 = cursor.read_f64_le().map_err(insufficient_data("kxq0"))?;
        let kxq1 = cursor.read_f64_le().map_err(insufficient_data("kxq1"))?;

        // Read num_at_cur_min (for Array8, this is num_zeros since cur_min=0)
        let num_zeros = cursor
            .read_u32_le()
            .map_err(insufficient_data("num_zeros"))?;
        let aux_count = cursor
            .read_u32_le()
            .map_err(insufficient_data("aux_count"))?;
        if num_zeros as usize > k || aux_count != 0 {
            return Err(Error::deserial(
                "HLL8 zero count must not exceed k and auxiliary count must be zero",
            ));
        }
        let registers = cursor
            .read_slice(k)
            .map_err(insufficient_data("HLL8 payload"))?;
        if registers
            .chunks(256)
            .any(|block| block.iter().fold(0u8, |acc, &value| acc | value) > 63)
        {
            return Err(Error::deserial("HLL8 register value exceeds 63"));
        }

        let bytes = registers.into();
        let estimator = Estimator::from_serialized(hip_accum, kxq0, kxq1, ooo);

        Ok(Self {
            lg_config_k,
            bytes,
            estimation: OnceLock::from(Estimation {
                num_zeros,
                estimator,
            }),
        })
    }

    pub fn serialize(&self, lg_config_k: u8) -> Vec<u8> {
        let estimation = self.estimation();
        let k = 1usize << lg_config_k;
        let total_size = HLL_PREAMBLE_SIZE + k;
        let mut bytes = BytesWriter::with_capacity(total_size);

        write_hll_preamble(
            &mut bytes,
            lg_config_k,
            HllType::Hll8,
            0,
            estimation.num_zeros,
            0,
            &estimation.estimator,
        );

        bytes.write_slice(&self.bytes);

        bytes.into_bytes()
    }

    pub fn serialize_as(&self, lg_config_k: u8, hll_type: HllType) -> Vec<u8> {
        match hll_type {
            HllType::Hll4 => self.serialize_as_hll4(lg_config_k),
            HllType::Hll6 => self.serialize_as_hll6(lg_config_k),
            HllType::Hll8 => self.serialize(lg_config_k),
        }
    }

    fn serialize_as_hll6(&self, lg_config_k: u8) -> Vec<u8> {
        let estimation = self.estimation();
        let k = 1u32 << lg_config_k;
        let num_bytes = num_bytes_for_k(k);
        let total_size = HLL_PREAMBLE_SIZE + num_bytes;
        let mut bytes = BytesWriter::with_capacity(total_size);

        write_hll_preamble(
            &mut bytes,
            lg_config_k,
            HllType::Hll6,
            0,
            estimation.num_zeros,
            0,
            &estimation.estimator,
        );

        // The zero fill also supplies the trailing padding byte that Array6 expects for its 16-bit
        // windows.
        let mut bytes = bytes.into_bytes();
        bytes.resize(total_size, 0);
        for (chunk, out) in self
            .bytes
            .chunks_exact(4)
            .zip(bytes[HLL_PREAMBLE_SIZE..].chunks_exact_mut(3))
        {
            let v0 = chunk[0].min(63);
            let v1 = chunk[1].min(63);
            let v2 = chunk[2].min(63);
            let v3 = chunk[3].min(63);
            out[0] = v0 | (v1 << 6);
            out[1] = (v1 >> 2) | (v2 << 4);
            out[2] = (v2 >> 4) | (v3 << 2);
        }

        bytes
    }

    fn serialize_as_hll4(&self, lg_config_k: u8) -> Vec<u8> {
        let estimation = self.estimation();
        let k = 1usize << lg_config_k;

        let cur_min = self.bytes.iter().copied().min().unwrap_or(0);
        let mut num_at_cur_min = 0u32;
        let mut aux_count = 0usize;
        for &val in &self.bytes {
            num_at_cur_min += u32::from(val == cur_min);
            aux_count += usize::from(val - cur_min >= AUX_TOKEN);
        }

        let num_bytes = k >> 1;
        let total_size = HLL_PREAMBLE_SIZE + num_bytes + (aux_count * COUPON_SIZE_BYTES);
        let mut bytes = BytesWriter::with_capacity(total_size);

        write_hll_preamble(
            &mut bytes,
            lg_config_k,
            HllType::Hll4,
            cur_min,
            num_at_cur_min,
            aux_count as u32,
            &estimation.estimator,
        );

        let mut bytes = bytes.into_bytes();
        bytes.resize(HLL_PREAMBLE_SIZE + num_bytes, 0);
        for (pair, out) in self
            .bytes
            .chunks_exact(2)
            .zip(&mut bytes[HLL_PREAMBLE_SIZE..])
        {
            let lo = (pair[0] - cur_min).min(AUX_TOKEN);
            let hi = (pair[1] - cur_min).min(AUX_TOKEN);
            *out = lo | (hi << 4);
        }

        if aux_count > 0 {
            for (slot, &val) in self.bytes.iter().enumerate() {
                if val - cur_min >= AUX_TOKEN {
                    bytes.extend_from_slice(&Coupon::pack(slot as u32, val).raw().to_le_bytes());
                }
            }
        }

        bytes
    }

    /// Returns an estimate of memory usage in bytes.
    pub fn estimated_size(&self) -> usize {
        self.bytes.len()
    }
}

/// Returns `2^-value` for a register value, without a division.
#[inline(always)]
fn inverse_power_of_two(value: u8) -> f64 {
    f64::from_bits((1023 - u64::from(value)) << 52)
}
