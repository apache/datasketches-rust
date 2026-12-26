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

//! The merging logic is somewhat involved, so it will be summarized here.
//!
//! First, we compare the K values of the union and the source sketch.
//!
//! If `source.K < union.K`, we reduce the union's K to match, which requires downsampling the
//! union's internal sketch.
//!
//! Here is how to perform the downsampling:
//!
//! If the union contains a bitMatrix, downsample it by row-wise ORing.
//!
//! If the union contains a sparse sketch, then create a new empty sketch, and walk the old target
//! sketch updating the new one (with modulo). At the end, check whether the new target sketch is
//! still in sparse mode (it might not be, because downsampling densifies the set of collected
//! coupons). If it is NOT in sparse mode, immediately convert it to a bitMatrix.
//!
//! At this point, we have `source.K >= union.K`. (We won't keep mentioning this, but in all the
//! following the source's row indices are used mod union.K while updating the union's sketch. That
//! takes care of the situation where `source.K < union.K`.)
//!
//! Case A: union is Sparse and source is Sparse. We walk the source sketch updating the union's
//! sketch. At the end, if the union's sketch is no longer in sparse mode, we convert it to a
//! bitMatrix.
//!
//! Case B: union is bitMatrix and source is Sparse. We walk the source sketch, setting bits in the
//! bitMatrix.
//!
//! In the remaining cases, we have flavor(source) > Sparse, so we immediately convert the union's
//! sketch to a bitMatrix (even if the union contains very few coupons). Then:
//!
//! Case C: union is bitMatrix and source is Hybrid or Pinned. Then we OR the source's sliding
//! window into the bitMatrix, and walk the source's table, setting bits in the bitMatrix.
//!
//! Case D: union is bitMatrix, and source is Sliding. Then we convert the source into a bitMatrix,
//! and OR it into the union's bitMatrix. (Important note; merely walking the source wouldn't work
//! because of the partially inverted Logic in the Sliding flavor, where the presence of coupons is
//! sometimes indicated by the ABSENCE of row_col pairs in the surprises table.)
//!
//! Result extraction and serialization:
//!
//! An accumulator is already a result sketch: [`CpcUnion::to_sketch`] clones it, while
//! [`CpcUnion::serialize`] borrows it directly. Its estimator state must therefore be maintained
//! during merging, including input adoption and downsampling, rather than repaired on export.
//!
//! A bit matrix has no sliding window or surprise table. [`CpcUnion::to_sketch`] reconstructs both
//! to return a mutable sketch, while [`CpcUnion::serialize`] streams the window bytes and ordered
//! coupon pairs directly from the matrix into the compressed encoder. Neither export path has the
//! stream history needed by HIP, so both emit the merged estimator state.

use std::fmt;
use std::iter::Empty;

use crate::codec::BytesReader;
use crate::codec::BytesWriter;
use crate::codec::assert::insufficient_data;
use crate::common::NumStdDev;
use crate::cpc::CpcSketch;
use crate::cpc::DEFAULT_LG_K;
use crate::cpc::Flavor;
use crate::cpc::compression::PairEncoder;
use crate::cpc::compression::decode_pairs;
use crate::cpc::compression::decode_window;
use crate::cpc::compression::decode_window_with;
use crate::cpc::compression::determine_pseudo_phase;
use crate::cpc::compression_data::COLUMN_PERMUTATIONS_FOR_DECODING;
use crate::cpc::compression_data::COLUMN_PERMUTATIONS_FOR_ENCODING;
use crate::cpc::count_bits_set_in_matrix;
use crate::cpc::determine_correct_offset;
use crate::cpc::determine_flavor;
use crate::cpc::estimator;
use crate::cpc::pair_table::PairTable;
use crate::cpc::serialization::CompressedPreamble;
use crate::cpc::serialization::serialize_compressed;
use crate::error::Error;
use crate::error::ErrorKind;
use crate::hash::DEFAULT_UPDATE_SEED;
use crate::hash::check_seed_hash;
use crate::hash::compute_seed_hash;

/// Union operator for CPC sketches.
#[derive(Clone)]
pub struct CpcUnion {
    // Effective precision can decrease when merging a smaller sketch.
    lg_k: u8,
    seed: u64,
    state: UnionState,
}

/// Working representation of the union's coupon set.
#[derive(Debug, Clone)]
enum UnionState {
    /// An empty or sparse sketch that can be exported directly.
    ///
    /// Every nonempty accumulator has `merge_flag = true`, including one adopted from a single
    /// input. Union results use the merged estimator consistently, regardless of whether the
    /// input's HIP history was retained by cloning or lost during table traversal. Empty
    /// accumulators keep `merge_flag = false` to preserve the existing empty-result encoding.
    Accumulator(CpcSketch),
    /// A full coupon matrix, used once an input or the accumulator outgrows sparse mode.
    ///
    /// Row-wise OR combines coupon sets without maintaining a sketch's compressed layout or
    /// estimator fields. Export derives the window and surprise pairs from the matrix on demand.
    BitMatrix(Vec<u64>),
}

impl Default for CpcUnion {
    fn default() -> Self {
        Self::new(DEFAULT_LG_K).unwrap()
    }
}

impl CpcUnion {
    /// Creates a new `CpcUnion` with the given `lg_k` and default seed.
    ///
    /// # Errors
    ///
    /// Returns an error if `lg_k` is not in the range `[4, 26]`.
    pub fn new(lg_k: u8) -> Result<Self, Error> {
        Self::with_seed(lg_k, DEFAULT_UPDATE_SEED)
    }

    /// Creates a new `CpcUnion` with the given `lg_k` and `seed`.
    ///
    /// # Errors
    ///
    /// Returns an error if `lg_k` is not in the range `[4, 26]`, or the computed seed hash is zero.
    pub fn with_seed(lg_k: u8, seed: u64) -> Result<Self, Error> {
        let sketch = CpcSketch::with_seed(lg_k, seed)?;
        let state = UnionState::Accumulator(sketch);
        Ok(Self { lg_k, seed, state })
    }

    /// Returns the current `lg_k`.
    ///
    /// Note that due to merging with source sketches that may have a lower `lg_k`, this value can
    /// be less than what the union object was configured with.
    pub fn lg_k(&self) -> u8 {
        self.lg_k
    }

    /// Returns whether the union is empty.
    pub fn is_empty(&self) -> bool {
        match &self.state {
            UnionState::Accumulator(sketch) => sketch.is_empty(),
            UnionState::BitMatrix(matrix) => matrix.iter().all(|&word| word == 0),
        }
    }

    /// Returns the estimated number of distinct items in the union.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::common::NumStdDev;
    /// use datasketches::cpc::CpcSketch;
    /// use datasketches::cpc::CpcUnion;
    ///
    /// let mut sketch = CpcSketch::new(12).unwrap();
    /// sketch.update("apple");
    /// let mut union = CpcUnion::new(12).unwrap();
    /// union.update(&sketch).unwrap();
    ///
    /// let estimate = union.estimate();
    /// assert!(union.lower_bound(NumStdDev::Two) <= estimate);
    /// assert!(estimate <= union.upper_bound(NumStdDev::Two));
    /// ```
    pub fn estimate(&self) -> f64 {
        match &self.state {
            UnionState::Accumulator(sketch) => sketch.estimate(),
            UnionState::BitMatrix(matrix) => {
                estimator::estimate(true, 0.0, self.lg_k, count_bits_set_in_matrix(matrix))
            }
        }
    }

    /// Returns the lower confidence bound on the cardinality at `num_std_dev` standard deviations.
    pub fn lower_bound(&self, num_std_dev: NumStdDev) -> f64 {
        match &self.state {
            UnionState::Accumulator(sketch) => sketch.lower_bound(num_std_dev),
            UnionState::BitMatrix(matrix) => estimator::lower_bound(
                true,
                0.0,
                self.lg_k,
                count_bits_set_in_matrix(matrix),
                num_std_dev,
            ),
        }
    }

    /// Returns the upper confidence bound on the cardinality at `num_std_dev` standard deviations.
    pub fn upper_bound(&self, num_std_dev: NumStdDev) -> f64 {
        match &self.state {
            UnionState::Accumulator(sketch) => sketch.upper_bound(num_std_dev),
            UnionState::BitMatrix(matrix) => estimator::upper_bound(
                true,
                0.0,
                self.lg_k,
                count_bits_set_in_matrix(matrix),
                num_std_dev,
            ),
        }
    }

    /// Returns the union result as a new sketch.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::cpc::CpcSketch;
    /// use datasketches::cpc::CpcUnion;
    ///
    /// let mut s1 = CpcSketch::new(12).unwrap();
    /// s1.update(&"apple");
    ///
    /// let mut s2 = CpcSketch::new(12).unwrap();
    /// s2.update(&"apple");
    /// s2.update(&"banana");
    ///
    /// let mut union = CpcUnion::new(12).unwrap();
    /// union.update(&s1).unwrap();
    /// union.update(&s2).unwrap();
    ///
    /// let result = union.to_sketch();
    /// assert_eq!(result.estimate().trunc(), 2.0);
    /// ```
    pub fn to_sketch(&self) -> CpcSketch {
        match &self.state {
            UnionState::Accumulator(sketch) => sketch.clone(),
            UnionState::BitMatrix(matrix) => {
                let lg_k = self.lg_k;

                let mut sketch = CpcSketch::with_seed(lg_k, self.seed).unwrap();
                let num_coupons = count_bits_set_in_matrix(matrix);
                sketch.num_coupons = num_coupons;
                let offset = determine_correct_offset(lg_k, num_coupons);
                sketch.window_offset = offset;

                // Build the window and pair table
                let k = 1 << lg_k;
                let mut sliding_window = vec![0u8; k];

                // LgSize = K/16; in some cases this will end up being oversized
                let new_table_lg_size = (lg_k - 4).max(2);
                let mut table = PairTable::new(new_table_lg_size, 6 + lg_k);

                // the following should work even when the offset is zero
                let clear_mask = (0xFFu64 << offset) ^ u64::MAX;
                let flip_mask = (1u64 << offset) - 1;
                let mut surprises = 0;

                // The snowplow effect was caused by processing the rows in order,
                // but we have fixed it by using a sufficiently large hash table.
                for i in 0..k {
                    let mut pattern = matrix[i];
                    sliding_window[i] = ((pattern >> offset) & 0xFF) as u8;
                    pattern &= clear_mask;
                    pattern ^= flip_mask; // this flipping converts surprising 0's to 1's
                    surprises |= pattern;
                    while pattern != 0 {
                        let col = pattern.trailing_zeros();
                        pattern ^= 1u64 << col; // erase the 1
                        let row_col = ((i as u32) << 6) | col;
                        let is_novel = table.maybe_insert(row_col);
                        assert!(is_novel);
                    }
                }

                // at this point we could shrink an oversized hash table, but the relative waste
                // isn't very big
                sketch.first_interesting_column = surprises.trailing_zeros() as u8;
                if sketch.first_interesting_column > offset {
                    sketch.first_interesting_column = offset; // corner case
                }

                // The matrix has no stream history, so the constructor's HIP fields cannot
                // estimate this result. The merged estimator uses only lg_k and num_coupons.
                sketch.sliding_window = sliding_window;
                sketch.surprising_value_table = Some(table);
                sketch.merge_flag = true;

                sketch
            }
        }
    }

    /// Serializes the union's result as a `CpcSketch`.
    ///
    /// Produces the same bytes as [`Self::to_sketch`] followed by [`CpcSketch::serialize`] without
    /// constructing an intermediate sketch.
    ///
    /// The serialized data can be read by other DataSketches implementations.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::cpc::CpcSketch;
    /// use datasketches::cpc::CpcUnion;
    ///
    /// let mut sketch = CpcSketch::new(12).unwrap();
    /// sketch.update("apple");
    ///
    /// let mut union = CpcUnion::new(12).unwrap();
    /// union.update(&sketch).unwrap();
    ///
    /// let result = CpcSketch::deserialize(&union.serialize()).unwrap();
    /// assert_eq!(result.estimate(), union.to_sketch().estimate());
    /// ```
    pub fn serialize(&self) -> Vec<u8> {
        match &self.state {
            UnionState::Accumulator(sketch) => sketch.serialize(),
            UnionState::BitMatrix(matrix) => serialize_bit_matrix(matrix, self.lg_k, self.seed),
        }
    }

    /// Updates this union with a `CpcSketch`.
    ///
    /// # Errors
    ///
    /// Returns an error if the seed of the provided sketch does not match the seed of this union.
    pub fn update(&mut self, sketch: &CpcSketch) -> Result<(), Error> {
        if self.seed != sketch.seed() {
            return Err(Error::invalid_argument(format!(
                "CPC sketch seed must match union seed: expected {}, got {}",
                self.seed,
                sketch.seed()
            )));
        }

        let flavor = sketch.flavor();
        if flavor == Flavor::Empty {
            return Ok(());
        }

        if sketch.lg_k() < self.lg_k {
            self.reduce_k(sketch.lg_k());
        }

        // if source is past SPARSE mode, make sure that union is a bitMatrix.
        if flavor > Flavor::Sparse {
            if let UnionState::Accumulator(old_sketch) = &self.state {
                if flavor == Flavor::Sliding && old_sketch.is_empty() && self.lg_k == sketch.lg_k()
                {
                    // At equal precision, each source row is already the result of OR with
                    // the corresponding zero row in the empty union.
                    self.state = UnionState::BitMatrix(sketch.build_bit_matrix());
                    return Ok(());
                }

                // convert the accumulator to a bit matrix
                let bit_matrix = old_sketch.build_bit_matrix();
                self.state = UnionState::BitMatrix(bit_matrix);
            }
        }

        match &mut self.state {
            UnionState::Accumulator(old_sketch) => {
                // [Case A] Sparse, bitMatrix == null, accumulator valid
                if flavor == Flavor::Sparse {
                    let old_flavor = old_sketch.flavor();
                    if old_flavor != Flavor::Sparse && old_flavor != Flavor::Empty {
                        unreachable!(
                            "unexpected old flavor in union accumulator: {:?}",
                            old_flavor
                        );
                    }

                    // Matching precision lets us reuse the table layout without reinserting
                    // coupons. Adoption still produces a union result, so it must use the merged
                    // estimator even though the cloned input may have a valid HIP history.
                    if old_flavor == Flavor::Empty && self.lg_k == sketch.lg_k() {
                        *old_sketch = sketch.clone();
                        old_sketch.merge_flag = true;
                        return Ok(());
                    }

                    merge_table_into_sketch(old_sketch, sketch.surprising_value_table());
                    let final_flavor = old_sketch.flavor();

                    // if the accumulator has graduated beyond sparse, switch to a bit matrix
                    // representation
                    if final_flavor > Flavor::Sparse {
                        let bit_matrix = old_sketch.build_bit_matrix();
                        self.state = UnionState::BitMatrix(bit_matrix);
                    }

                    return Ok(());
                }

                // If flavor is past SPARSE mode, the state must have been converted to bitMatrix.
                // Otherwise, the EMPTY case was handled at the start of this method, and the
                // SPARSE case was handled above.
                unreachable!("unexpected flavor in union accumulator: {:?}", flavor);
            }
            UnionState::BitMatrix(old_matrix) => {
                if flavor == Flavor::Sparse {
                    // [Case B] Sparse, bitMatrix valid, accumulator == null
                    or_table_into_matrix(old_matrix, self.lg_k, sketch.surprising_value_table());
                    return Ok(());
                }

                if matches!(flavor, Flavor::Hybrid | Flavor::Pinned) {
                    // [Case C] Hybrid, bitMatrix valid, accumulator == null
                    // [Case C] Pinned, bitMatrix valid, accumulator == null
                    // Hybrid and Pinned windows occupy columns 0 through 7.
                    debug_assert_eq!(sketch.window_offset, 0);
                    or_rows_into_matrix(old_matrix, &sketch.sliding_window);
                    or_table_into_matrix(old_matrix, self.lg_k, sketch.surprising_value_table());
                    return Ok(());
                }

                // [Case D] Sliding, bitMatrix valid, accumulator == null
                // SLIDING mode involves inverted logic, so we cannot just walk the source sketch.
                // Instead, we convert it to a bitMatrix that can be ORed into the destination.
                assert_eq!(flavor, Flavor::Sliding);
                let src_matrix = sketch.build_bit_matrix();
                or_rows_into_matrix(old_matrix, &src_matrix);
            }
        }
        Ok(())
    }

    /// Updates this union directly from one serialized [`CpcSketch`].
    ///
    /// With this union's `seed`, this is equivalent to
    /// `update(&CpcSketch::deserialize_with(bytes, SeededDeserializer::new(seed))?)`
    /// except that a seed hash mismatch returns `InvalidArgument`.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if the serialized seed hash differs from this union's seed hash,
    /// even for an empty sketch. Returns `InvalidData` for malformed or truncated input or trailing
    /// bytes. An error leaves this union unchanged.
    ///
    /// # Cross-language compatibility
    ///
    /// Also accepts data serialized by other DataSketches implementations.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::cpc::CpcSketch;
    /// use datasketches::cpc::CpcUnion;
    ///
    /// let mut sketch = CpcSketch::new(12).unwrap();
    /// sketch.update("apple");
    /// let mut union = CpcUnion::new(12).unwrap();
    /// union.update_serialized(&sketch.serialize()).unwrap();
    /// assert_eq!(union.to_sketch().estimate(), 1.0);
    /// ```
    pub fn update_serialized(&mut self, bytes: &[u8]) -> Result<(), Error> {
        // Finish the whole-image check before committing any changes, including a reduction in K.
        let (preamble, window_bytes, payload_bytes) =
            BytesReader::decode_complete(bytes, "CPC", |cursor| {
                let preamble = CompressedPreamble::read(cursor)?;
                check_seed_hash(
                    compute_seed_hash(self.seed, ErrorKind::InvalidArgument)?,
                    preamble.seed_hash,
                    "serialized CpcSketch",
                    ErrorKind::InvalidArgument,
                )?;
                let (window_bytes, payload_bytes) = preamble.payload_lengths()?;
                cursor
                    .read_slice(payload_bytes)
                    .map_err(insufficient_data("CPC compressed payload"))?;
                Ok((preamble, window_bytes, payload_bytes))
            })?;
        let CompressedPreamble {
            lg_k: src_lg_k,
            flavor,
            num_coupons,
            table_num_entries,
            window_offset,
            ..
        } = preamble;
        if flavor == Flavor::Empty {
            return Ok(());
        }

        let (window_data, table_data) = bytes[bytes.len() - payload_bytes..].split_at(window_bytes);
        let mut pairs = decode_pairs(table_data, table_num_entries, src_lg_k)?;
        let empty = matches!(&self.state, UnionState::Accumulator(sketch) if sketch.is_empty());
        if flavor == Flavor::Sparse {
            // Build the final table before reducing K, since table construction can fail.
            let table = if empty && src_lg_k <= self.lg_k {
                Some(PairTable::from_slots(
                    src_lg_k,
                    num_coupons,
                    std::mem::take(&mut pairs),
                )?)
            } else {
                None
            };
            if src_lg_k < self.lg_k {
                self.reduce_k(src_lg_k);
            }
            if let UnionState::Accumulator(sketch) = &mut self.state {
                sketch.merge_flag = true;
                if let Some(table) = table {
                    sketch.num_coupons = num_coupons;
                    sketch.first_interesting_column = preamble.first_interesting_column;
                    sketch.surprising_value_table = Some(table);
                    return Ok(());
                }
                let mask = ((1u64 << (self.lg_k + 6)) - 1) as u32;
                // Scatter sorted pairs to avoid long linear-probing runs.
                let n = pairs.len().next_power_of_two();
                let stride = ((0.6180339887498949 * n as f64) as usize) | 1;
                let mut scattered =
                    (0..n).filter_map(|i| pairs.get(i.wrapping_mul(stride) & (n - 1)));
                while let Some(&pair) = scattered.next() {
                    sketch.row_col_update(pair & mask);
                    if sketch.flavor() > Flavor::Sparse {
                        let mut matrix = sketch.build_bit_matrix();
                        let row_mask = matrix.len() - 1;
                        for &pair in scattered {
                            matrix[(pair >> 6) as usize & row_mask] |= 1u64 << (pair & 63);
                        }
                        self.state = UnionState::BitMatrix(matrix);
                        return Ok(());
                    }
                }
                return Ok(());
            }
        }

        if matches!(flavor, Flavor::Sparse | Flavor::Hybrid) {
            let matrix = self.matrix_for_merge(src_lg_k);
            let mask = matrix.len() - 1;
            for pair in pairs {
                matrix[(pair >> 6) as usize & mask] |= 1u64 << (pair & 63);
            }
            return Ok(());
        }

        if window_offset == 0 {
            for &pair in &pairs {
                if (pair & 63) >= 56 || pair + 8 == u32::MAX {
                    return Err(Error::deserial(format!(
                        "Invalid CPC pinned table pair: {pair}"
                    )));
                }
            }

            if empty && src_lg_k <= self.lg_k {
                let mut matrix = Vec::with_capacity(1 << src_lg_k);
                decode_window_with(window_data, src_lg_k, num_coupons, |_, byte| {
                    matrix.push(u64::from(byte));
                })?;
                for pair in pairs {
                    matrix[(pair >> 6) as usize] |= 1u64 << ((pair & 63) + 8);
                }
                self.lg_k = src_lg_k;
                self.state = UnionState::BitMatrix(matrix);
                return Ok(());
            }

            let new_lg_k = self.lg_k.min(src_lg_k);
            let row_mask = (1usize << new_lg_k) - 1;
            if matches!(&self.state, UnionState::Accumulator(_)) || src_lg_k < self.lg_k {
                let mut matrix = vec![0u64; 1 << new_lg_k];
                decode_window_with(window_data, src_lg_k, num_coupons, |row, byte| {
                    matrix[row & row_mask] |= u64::from(byte);
                })?;
                for pair in pairs {
                    matrix[(pair >> 6) as usize & row_mask] |= 1u64 << ((pair & 63) + 8);
                }
                match &self.state {
                    UnionState::Accumulator(sketch) => {
                        if !sketch.is_empty() {
                            or_table_into_matrix(
                                &mut matrix,
                                new_lg_k,
                                sketch.surprising_value_table(),
                            );
                        }
                    }
                    UnionState::BitMatrix(old) => or_rows_into_matrix(&mut matrix, old),
                }
                self.lg_k = new_lg_k;
                self.state = UnionState::BitMatrix(matrix);
            } else {
                let window = decode_window(window_data, src_lg_k, num_coupons)?;
                let UnionState::BitMatrix(matrix) = &mut self.state else {
                    unreachable!()
                };
                or_rows_into_matrix(matrix, &window);
                for pair in pairs {
                    matrix[(pair >> 6) as usize & row_mask] |= 1u64 << ((pair & 63) + 8);
                }
            }
            return Ok(());
        }

        let phase = determine_pseudo_phase(src_lg_k, num_coupons);
        let permutation = &COLUMN_PERMUTATIONS_FOR_DECODING[phase as usize];
        let flip_mask = (1u64 << window_offset) - 1;
        for pair in &mut pairs {
            let col = (*pair & 63) as usize;
            if col >= 56 {
                return Err(Error::deserial(format!(
                    "Invalid CPC sliding table pair: {pair}"
                )));
            }
            let decoded_col = (permutation[col] + window_offset + 8) & 63;
            let decoded = (*pair & !63) | u32::from(decoded_col);
            if decoded == u32::MAX {
                return Err(Error::deserial(
                    "CPC pair uses the reserved empty-table sentinel",
                ));
            }
            *pair = decoded;
        }

        if empty && src_lg_k <= self.lg_k {
            let mut matrix = Vec::with_capacity(1 << src_lg_k);
            decode_window_with(window_data, src_lg_k, num_coupons, |_, byte| {
                matrix.push(flip_mask | (u64::from(byte) << window_offset));
            })?;
            for pair in pairs {
                matrix[(pair >> 6) as usize] ^= 1u64 << (pair & 63);
            }
            self.lg_k = src_lg_k;
            self.state = UnionState::BitMatrix(matrix);
            return Ok(());
        }

        let window = decode_window(window_data, src_lg_k, num_coupons)?;
        let matrix = self.matrix_for_merge(src_lg_k);
        let row_mask = matrix.len() - 1;
        // Late surprises only set bits. Resolve missing early coupons before folding each row.
        let mut early_len = 0;
        for i in 0..pairs.len() {
            let pair = pairs[i];
            if (pair & 63) >= u32::from(window_offset) {
                matrix[(pair >> 6) as usize & row_mask] |= 1u64 << (pair & 63);
            } else {
                pairs[early_len] = pair;
                early_len += 1;
            }
        }

        let early = &pairs[..early_len];
        let mut cursor = 0;
        for group in early.chunk_by(|a, b| a >> 6 == b >> 6) {
            let row = (group[0] >> 6) as usize;
            or_shifted_window_run(
                matrix,
                &window[cursor..row],
                cursor,
                window_offset,
                flip_mask,
            );
            let mut early_mask = 0u64;
            for &pair in group {
                early_mask |= 1u64 << (pair & 63);
            }
            matrix[row & row_mask] |=
                (flip_mask ^ early_mask) | (u64::from(window[row]) << window_offset);
            cursor = row + 1;
        }
        or_shifted_window_run(matrix, &window[cursor..], cursor, window_offset, flip_mask);
        Ok(())
    }

    fn matrix_for_merge(&mut self, src_lg_k: u8) -> &mut [u64] {
        if let UnionState::Accumulator(sketch) = &self.state {
            // Fold the accumulator straight into the destination at its final precision.
            self.lg_k = self.lg_k.min(src_lg_k);
            let mut matrix = vec![0; 1 << self.lg_k];
            if !sketch.is_empty() {
                or_table_into_matrix(&mut matrix, self.lg_k, sketch.surprising_value_table());
            }
            self.state = UnionState::BitMatrix(matrix);
        } else if src_lg_k < self.lg_k {
            self.reduce_k(src_lg_k);
        }
        let UnionState::BitMatrix(matrix) = &mut self.state else {
            unreachable!()
        };
        matrix
    }

    fn reduce_k(&mut self, new_lg_k: u8) {
        match &mut self.state {
            UnionState::Accumulator(sketch) => {
                if sketch.is_empty() {
                    self.lg_k = new_lg_k;
                    self.state =
                        UnionState::Accumulator(CpcSketch::with_seed(new_lg_k, self.seed).unwrap());
                    return;
                }

                let mut new_sketch = CpcSketch::with_seed(new_lg_k, self.seed).unwrap();
                merge_table_into_sketch(&mut new_sketch, sketch.surprising_value_table());

                let final_new_flavor = new_sketch.flavor();
                // SV table had to have something in it
                assert_ne!(final_new_flavor, Flavor::Empty);
                if final_new_flavor == Flavor::Sparse {
                    self.lg_k = new_lg_k;
                    self.state = UnionState::Accumulator(new_sketch);
                    return;
                }

                // the new sketch has graduated beyond sparse, so convert to bitMatrix
                self.lg_k = new_lg_k;
                self.state = UnionState::BitMatrix(new_sketch.build_bit_matrix());
            }
            UnionState::BitMatrix(matrix) => {
                let new_k = 1 << new_lg_k;
                let mut new_matrix = vec![0; new_k];
                or_rows_into_matrix(&mut new_matrix, matrix);
                self.lg_k = new_lg_k;
                self.state = UnionState::BitMatrix(new_matrix);
            }
        }
    }

    /// Returns an estimate of the union's memory usage in bytes.
    pub fn estimated_size(&self) -> usize {
        match &self.state {
            UnionState::Accumulator(sketch) => sketch.estimated_size(),
            UnionState::BitMatrix(matrix) => matrix.capacity() * size_of::<u64>(),
        }
    }
}

impl fmt::Debug for CpcUnion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (state, num_coupons) = match &self.state {
            UnionState::Accumulator(sketch) => ("Accumulator", sketch.num_coupons),
            UnionState::BitMatrix(matrix) => ("BitMatrix", count_bits_set_in_matrix(matrix)),
        };

        f.debug_struct("CpcUnion")
            .field("lg_k", &self.lg_k())
            .field("seed", &self.seed)
            .field("state", &state)
            .field("is_empty", &(num_coupons == 0))
            .field("num_coupons", &num_coupons)
            .finish()
    }
}

fn or_table_into_matrix(dst_matrix: &mut [u64], dst_lg_k: u8, src_table: &PairTable) {
    let dst_mask = (1 << dst_lg_k) - 1; // downsamples when dst_lg_k < src_lg_k
    let slots = src_table.slots();
    for &row_col in slots.iter() {
        if row_col != u32::MAX {
            let src_row = (row_col >> 6) as usize;
            let src_col = (row_col & 63) as usize;
            let dst_row = src_row & dst_mask;
            dst_matrix[dst_row] |= 1u64 << src_col;
        }
    }
}

fn or_rows_into_matrix<T: Copy + Into<u64>>(dst: &mut [u64], src: &[T]) {
    // Folding keeps the low row bits, so every destination-sized block maps to the same rows.
    let blocks = src.chunks_exact(dst.len());
    debug_assert!(blocks.remainder().is_empty());
    for block in blocks {
        for (row, &bits) in dst.iter_mut().zip(block) {
            *row |= bits.into();
        }
    }
}

fn or_shifted_window_run(
    matrix: &mut [u64],
    mut window: &[u8],
    cursor: usize,
    window_offset: u8,
    flip_mask: u64,
) {
    let mut start = cursor & (matrix.len() - 1);
    while !window.is_empty() {
        let (run, rest) = window.split_at(window.len().min(matrix.len() - start));
        for (word, &byte) in matrix[start..].iter_mut().zip(run) {
            *word |= flip_mask | (u64::from(byte) << window_offset);
        }
        window = rest;
        start = 0;
    }
}

fn merge_table_into_sketch(sketch: &mut CpcSketch, table: &PairTable) {
    assert!(sketch.lg_k() <= 26);
    // Table traversal cannot preserve the stream order required by the HIP estimator.
    sketch.merge_flag = true;

    let slots = table.slots();
    let num_slots = slots.len() as u32;

    // downsamples when dst lgK < src LgK
    let dst_mask = (((1u64 << sketch.lg_k()) - 1) << 6) | 63;
    // Using a golden ratio stride fixes the snowplow effect.
    let mut stride = (0.6180339887498949 * (num_slots as f64)) as u32;
    assert!(stride >= 2);
    if stride == ((stride >> 1) << 1) {
        // force the stride to be odd
        stride += 1;
    }
    assert!((stride >= 3) && (stride < num_slots));

    let mut k = 0;
    for _ in 0..num_slots {
        k &= num_slots - 1;
        let row_col = slots[k as usize];
        if row_col != u32::MAX {
            sketch.row_col_update(row_col & (dst_mask as u32));
        }
        k += stride;
    }
}

fn serialize_bit_matrix(matrix: &[u64], lg_k: u8, seed: u64) -> Vec<u8> {
    let seed_hash = compute_seed_hash(seed, ErrorKind::InvalidArgument)
        .expect("union seed was validated at construction");
    let num_coupons = count_bits_set_in_matrix(matrix);
    let flavor = determine_flavor(lg_k, num_coupons);

    match flavor {
        Flavor::Empty => {
            serialize_compressed(lg_k, seed_hash, 0, 0, None, None::<Empty<u8>>, 0, |_| 0)
        }
        Flavor::Sparse | Flavor::Hybrid => serialize_compressed(
            lg_k,
            seed_hash,
            0,
            num_coupons,
            None,
            None::<Empty<u8>>,
            num_coupons,
            |bytes| encode_all_matrix_pairs(matrix, num_coupons, lg_k, bytes),
        ),
        Flavor::Pinned => {
            let table_num_entries = matrix.iter().map(|&word| (word >> 8).count_ones()).sum();
            let window = matrix.iter().map(|&word| (word & 0xFF) as u8);
            serialize_compressed(
                lg_k,
                seed_hash,
                0,
                num_coupons,
                None,
                Some(window),
                table_num_entries,
                |bytes| encode_pinned_matrix_pairs(matrix, table_num_entries, lg_k, bytes),
            )
        }
        Flavor::Sliding => {
            let offset = determine_correct_offset(lg_k, num_coupons);
            let clear_mask = (0xFFu64 << offset) ^ u64::MAX;
            let flip_mask = (1u64 << offset) - 1;
            let mut surprises = 0u64;
            let mut table_num_entries = 0u32;
            for &word in matrix {
                let pattern = (word & clear_mask) ^ flip_mask;
                surprises |= pattern;
                table_num_entries += pattern.count_ones();
            }
            let first_interesting_column = (surprises.trailing_zeros() as u8).min(offset);
            let window = matrix.iter().map(|&word| ((word >> offset) & 0xFF) as u8);
            serialize_compressed(
                lg_k,
                seed_hash,
                first_interesting_column,
                num_coupons,
                None,
                Some(window),
                table_num_entries,
                |bytes| {
                    encode_sliding_matrix_pairs(
                        matrix,
                        lg_k,
                        num_coupons,
                        offset,
                        clear_mask,
                        flip_mask,
                        table_num_entries,
                        bytes,
                    )
                },
            )
        }
    }
}

/// Streams all set `(row, col)` bits in ascending row-major order.
fn encode_all_matrix_pairs(
    matrix: &[u64],
    num_pairs: u32,
    lg_k: u8,
    bytes: &mut BytesWriter,
) -> usize {
    let mut encoder = PairEncoder::new(num_pairs, lg_k, bytes);
    for (row, &word) in matrix.iter().enumerate() {
        let row_prefix = (row as u32) << 6;
        let mut pattern = word;
        while pattern != 0 {
            let col = pattern.trailing_zeros();
            pattern &= pattern - 1;
            encoder.write_pair(row_prefix | col);
        }
    }
    encoder.finish()
}

/// Streams post-window `(row, col - 8)` surprise bits (`col >= 8`) in ascending row-major order.
fn encode_pinned_matrix_pairs(
    matrix: &[u64],
    num_pairs: u32,
    lg_k: u8,
    bytes: &mut BytesWriter,
) -> usize {
    let mut encoder = PairEncoder::new(num_pairs, lg_k, bytes);
    for (row, &word) in matrix.iter().enumerate() {
        let row_prefix = (row as u32) << 6;
        let mut shifted = word >> 8;
        while shifted != 0 {
            let reduced_col = shifted.trailing_zeros();
            shifted &= shifted - 1;
            encoder.write_pair(row_prefix | reduced_col);
        }
    }
    encoder.finish()
}

/// Streams sliding-flavor surprise pairs row by row, sorting permuted columns within each row.
fn encode_sliding_matrix_pairs(
    matrix: &[u64],
    lg_k: u8,
    num_coupons: u32,
    offset: u8,
    clear_mask: u64,
    flip_mask: u64,
    num_pairs: u32,
    bytes: &mut BytesWriter,
) -> usize {
    debug_assert!(offset <= 56);
    let pseudo_phase = determine_pseudo_phase(lg_k, num_coupons);
    let permutation = &COLUMN_PERMUTATIONS_FOR_ENCODING[pseudo_phase as usize];
    let col_shift = 56 - offset;
    let mut encoder = PairEncoder::new(num_pairs, lg_k, bytes);
    let mut row_cols = [0u8; 56];

    for (row, &word) in matrix.iter().enumerate() {
        let mut pattern = (word & clear_mask) ^ flip_mask;
        if pattern == 0 {
            continue;
        }

        let row_prefix = (row as u32) << 6;
        let first_col = pattern.trailing_zeros() as u8;
        pattern &= pattern - 1;
        let first_perm = permutation[((first_col + col_shift) & 63) as usize];
        if pattern == 0 {
            encoder.write_pair(row_prefix | u32::from(first_perm));
            continue;
        }

        row_cols[0] = first_perm;
        let mut len = 1;
        while pattern != 0 {
            let col = pattern.trailing_zeros() as u8;
            pattern &= pattern - 1;
            row_cols[len] = permutation[((col + col_shift) & 63) as usize];
            len += 1;
        }

        // Rows are visited in ascending order; only permuted columns within this row need sorting.
        for i in 1..len {
            let key = row_cols[i];
            let mut j = i;
            while j > 0 && row_cols[j - 1] > key {
                row_cols[j] = row_cols[j - 1];
                j -= 1;
            }
            row_cols[j] = key;
        }
        for &perm_col in &row_cols[..len] {
            encoder.write_pair(row_prefix | u32::from(perm_col));
        }
    }
    encoder.finish()
}
