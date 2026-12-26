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
use crate::codec::assert::ensure_preamble_ints_is;
use crate::codec::assert::ensure_serial_version_is;
use crate::codec::assert::insufficient_data;
use crate::codec::family::Family;
use crate::cpc::Flavor;
use crate::cpc::MAX_LG_K;
use crate::cpc::MIN_LG_K;
use crate::cpc::compression::encode_window;
use crate::cpc::compression::estimated_encoded_pair_bytes;
use crate::cpc::compression::estimated_encoded_window_bytes;
use crate::cpc::determine_correct_offset;
use crate::cpc::determine_flavor;
use crate::error::Error;

const SERIAL_VERSION: u8 = 1;
const FLAG_COMPRESSED: u8 = 1;
const FLAG_HAS_HIP: u8 = 2;
const FLAG_HAS_TABLE: u8 = 3;
const FLAG_HAS_WINDOW: u8 = 4;

#[derive(Debug, Clone, Copy)]
pub struct HipValues {
    pub kxp: f64,
    pub est_accum: f64,
}

/// Compressed CPC wire layouts after the fixed eight-byte header, in field order:
///
/// - Empty: no fields, even with `FLAG_HAS_HIP`.
/// - Table only: `num_coupons`, `table_data_words`, optional HIP. The table has `num_coupons`
///   entries.
/// - Window only: `num_coupons`, `window_data_words`, optional HIP. The table has zero entries.
/// - Table and window: `num_coupons`, `table_num_entries`, optional HIP, `table_data_words`,
///   `window_data_words`.
///
/// The HIP pair (`kxp: f64`, `hip_est_accum: f64`) precedes the lengths only in the combined
/// layout. Payload bytes follow in window-first, then table order.
pub struct CompressedPreamble {
    pub lg_k: u8,
    pub first_interesting_column: u8,
    pub seed_hash: u16,
    /// Fresh empty sketches set `FLAG_HAS_HIP` without writing HIP values, so `!has_hip`
    /// determines the merge flag.
    pub has_hip: bool,
    pub flavor: Flavor,
    pub window_offset: u8,
    pub num_coupons: u32,
    pub table_num_entries: u32,
    pub table_data_words: usize,
    pub window_data_words: usize,
    pub hip: Option<HipValues>,
}

impl CompressedPreamble {
    pub fn read(cursor: &mut BytesReader<'_>) -> Result<Self, Error> {
        let preamble_ints = cursor
            .read_u8()
            .map_err(insufficient_data("preamble_ints"))?;
        let serial_version = cursor
            .read_u8()
            .map_err(insufficient_data("serial_version"))?;
        let family_id = cursor.read_u8().map_err(insufficient_data("family_id"))?;
        Family::CPC.validate_id(family_id)?;
        ensure_serial_version_is(SERIAL_VERSION, serial_version)?;

        let lg_k = cursor.read_u8().map_err(insufficient_data("lg_k"))?;
        let first_interesting_column = cursor
            .read_u8()
            .map_err(insufficient_data("first_interesting_column"))?;
        if !(MIN_LG_K..=MAX_LG_K).contains(&lg_k) {
            return Err(Error::deserial(format!("lg_k out of range; got {}", lg_k)));
        }

        let flags = cursor.read_u8().map_err(insufficient_data("flags"))?;
        if flags & (1 << FLAG_COMPRESSED) == 0 {
            return Err(Error::deserial("only compressed sketches are supported"));
        }
        let has_hip = flags & (1 << FLAG_HAS_HIP) != 0;
        let has_table = flags & (1 << FLAG_HAS_TABLE) != 0;
        let has_window = flags & (1 << FLAG_HAS_WINDOW) != 0;

        let seed_hash = cursor
            .read_u16_le()
            .map_err(insufficient_data("seed_hash"))?;

        let num_coupons = if has_table || has_window {
            read_u32(cursor, "num_coupons")?
        } else {
            0
        };
        if u64::from(num_coupons) > 64 * (1u64 << lg_k) {
            return Err(Error::deserial(format!(
                "num_coupons ({}) exceeds coupon space for lg_k = {}",
                num_coupons, lg_k
            )));
        }

        let window_offset = determine_correct_offset(lg_k, num_coupons);
        if window_offset > 56 {
            return Err(Error::deserial(format!(
                "CPC sliding window offset is invalid: {window_offset}"
            )));
        }
        if first_interesting_column > window_offset {
            return Err(Error::deserial(format!(
                "first_interesting_column ({first_interesting_column}) exceeds window offset ({window_offset})"
            )));
        }

        // A valid sketch stores a sliding window exactly for the pinned and sliding flavors, and
        // stores its coupons in the surprising-value table for the sparse and hybrid flavors. The
        // flavor is fully determined by `lg_k` and `num_coupons`, so the flags must agree with it.
        let flavor = determine_flavor(lg_k, num_coupons);
        let window_expected = matches!(flavor, Flavor::Pinned | Flavor::Sliding);
        if has_window != window_expected {
            return Err(Error::deserial(format!(
                "sliding-window flag ({}) is inconsistent with the {:?} flavor",
                has_window, flavor
            )));
        }
        if matches!(flavor, Flavor::Empty) && has_table {
            return Err(Error::deserial(
                "table flag must be unset for the Empty flavor",
            ));
        }
        if matches!(flavor, Flavor::Sparse | Flavor::Hybrid) && !has_table {
            return Err(Error::deserial(format!(
                "table flag is unset but required for the {:?} flavor",
                flavor
            )));
        }

        let expected_preamble_ints =
            make_preamble_ints(num_coupons, has_hip, has_table, has_window);
        ensure_preamble_ints_is(expected_preamble_ints, preamble_ints)?;

        let (table_num_entries, table_data_words, window_data_words, hip) =
            match (has_table, has_window) {
                (false, false) => (0, 0, 0, None),
                (true, false) => {
                    let words = read_u32(cursor, "table_data_words")?;
                    (num_coupons, words, 0, read_hip(cursor, has_hip)?)
                }
                (false, true) => {
                    let words = read_u32(cursor, "window_data_words")?;
                    (0, 0, words, read_hip(cursor, has_hip)?)
                }
                (true, true) => {
                    let entries = read_u32(cursor, "table_num_entries")?;
                    // Sliding tables also record missing coupons before the eight-column window.
                    let max_entries = if flavor == Flavor::Sliding {
                        56u32 << lg_k
                    } else {
                        num_coupons
                    };
                    if entries > max_entries {
                        return Err(Error::deserial(format!(
                            "table_num_entries ({entries}) exceeds the maximum ({max_entries})"
                        )));
                    }
                    let hip = read_hip(cursor, has_hip)?;
                    let table_words = read_u32(cursor, "table_data_words")?;
                    let window_words = read_u32(cursor, "window_data_words")?;
                    (entries, table_words, window_words, hip)
                }
            };
        Ok(Self {
            lg_k,
            first_interesting_column,
            seed_hash,
            has_hip,
            flavor,
            window_offset,
            num_coupons,
            table_num_entries,
            table_data_words: table_data_words as usize,
            window_data_words: window_data_words as usize,
            hip,
        })
    }

    /// Returns the window length and the total payload length in bytes.
    pub fn payload_lengths(&self) -> Result<(usize, usize), Error> {
        if self.table_num_entries as usize > isize::MAX as usize / size_of::<u32>() {
            return Err(Error::deserial(
                "CPC decoded table exceeds allocation limit",
            ));
        }
        // Each pair and each window byte requires at least one bit in its compressed stream.
        if self.table_num_entries as usize > self.table_data_words.saturating_mul(32) {
            return Err(Error::deserial(format!(
                "table_num_entries ({}) exceeds capacity of table data ({} words)",
                self.table_num_entries, self.table_data_words
            )));
        }
        if matches!(self.flavor, Flavor::Pinned | Flavor::Sliding)
            && self.window_data_words.saturating_mul(32) < (1 << self.lg_k)
        {
            return Err(Error::deserial(format!(
                "window data ({} words) is too short for lg_k = {}",
                self.window_data_words, self.lg_k
            )));
        }

        let window_data_bytes = self.window_data_words.checked_mul(4).ok_or_else(|| {
            Error::deserial("CPC window data word count overflows payload length")
        })?;
        let table_data_bytes = self
            .table_data_words
            .checked_mul(4)
            .ok_or_else(|| Error::deserial("CPC table data word count overflows payload length"))?;
        let payload_bytes = window_data_bytes
            .checked_add(table_data_bytes)
            .ok_or_else(|| Error::deserial("CPC payload length overflows"))?;
        Ok((window_data_bytes, payload_bytes))
    }
}

fn read_u32(cursor: &mut BytesReader<'_>, field: &'static str) -> Result<u32, Error> {
    cursor.read_u32_le().map_err(insufficient_data(field))
}

fn read_hip(cursor: &mut BytesReader<'_>, has_hip: bool) -> Result<Option<HipValues>, Error> {
    if !has_hip {
        return Ok(None);
    }
    Ok(Some(HipValues {
        kxp: cursor.read_f64_le().map_err(insufficient_data("kxp"))?,
        est_accum: cursor
            .read_f64_le()
            .map_err(insufficient_data("hip_est_accum"))?,
    }))
}

fn make_preamble_ints(num_coupons: u32, has_hip: bool, has_table: bool, has_window: bool) -> u8 {
    let mut preamble_ints = 2;
    if num_coupons > 0 {
        preamble_ints += 1; // number of coupons
        if has_hip {
            preamble_ints += 4; // HIP
        }
        if has_table {
            preamble_ints += 1; // table data length
            // number of values (if there is no window it is the same as number of coupons)
            if has_window {
                preamble_ints += 1;
            }
        }
        if has_window {
            preamble_ints += 1; // window length
        }
    }
    preamble_ints
}

pub fn serialize_compressed<W, F>(
    lg_k: u8,
    seed_hash: u16,
    first_interesting_column: u8,
    num_coupons: u32,
    hip: Option<(f64, f64)>,
    window: Option<W>,
    table_num_entries: u32,
    encode_table: F,
) -> Vec<u8>
where
    W: IntoIterator<Item = u8>,
    F: FnOnce(&mut BytesWriter) -> usize,
{
    let has_hip = hip.is_some();
    let has_window = window.is_some();
    let has_table = table_num_entries > 0;
    let preamble_ints = make_preamble_ints(num_coupons, has_hip, has_table, has_window);
    let header_bytes = usize::from(preamble_ints) * size_of::<u32>();
    let payload_bytes = if num_coupons == 0 {
        0
    } else {
        let window_bytes = if has_window {
            estimated_encoded_window_bytes(lg_k, num_coupons)
        } else {
            0
        };
        window_bytes + estimated_encoded_pair_bytes(table_num_entries, lg_k)
    };

    let mut bytes = BytesWriter::with_capacity(header_bytes + payload_bytes);
    bytes.write_u8(preamble_ints);
    bytes.write_u8(SERIAL_VERSION);
    bytes.write_u8(Family::CPC.id);
    bytes.write_u8(lg_k);
    bytes.write_u8(first_interesting_column);
    let flags = (1 << FLAG_COMPRESSED)
        | (u8::from(has_hip) << FLAG_HAS_HIP)
        | (u8::from(has_table) << FLAG_HAS_TABLE)
        | (u8::from(has_window) << FLAG_HAS_WINDOW);
    bytes.write_u8(flags);
    bytes.write_u16_le(seed_hash);

    if num_coupons == 0 {
        return bytes.into_bytes();
    }

    bytes.write_u32_le(num_coupons);
    let mut words_offset = 12;
    if has_table && has_window {
        // if there is no window it is the same as number of coupons
        bytes.write_u32_le(table_num_entries);
        words_offset += 4;
        // See CompressedPreamble: HIP precedes both lengths in the combined layout.
        if let Some((kxp, hip_est_accum)) = hip {
            bytes.write_f64_le(kxp);
            bytes.write_f64_le(hip_est_accum);
            words_offset += 16;
        }
    }
    let table_words_offset = words_offset;
    if has_table {
        bytes.write_u32_le(0);
        words_offset += 4;
    }
    let window_words_offset = words_offset;
    if has_window {
        bytes.write_u32_le(0);
    }
    // See CompressedPreamble: HIP follows the length in single-payload layouts.
    if !(has_table && has_window) {
        if let Some((kxp, hip_est_accum)) = hip {
            bytes.write_f64_le(kxp);
            bytes.write_f64_le(hip_est_accum);
        }
    }

    let window_words = window.map(|w| encode_window(w, lg_k, num_coupons, &mut bytes));
    let table_words = has_table.then(|| encode_table(&mut bytes));

    let mut out = bytes.into_bytes();
    if let Some(table_words) = table_words {
        debug_assert!(table_words <= u32::MAX as usize);
        out[table_words_offset..table_words_offset + 4]
            .copy_from_slice(&(table_words as u32).to_le_bytes());
    }
    if let Some(window_words) = window_words {
        debug_assert!(window_words <= u32::MAX as usize);
        out[window_words_offset..window_words_offset + 4]
            .copy_from_slice(&(window_words as u32).to_le_bytes());
    }
    out
}
