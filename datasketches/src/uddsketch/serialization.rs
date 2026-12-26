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
use crate::codec::family::Family;
use crate::codec::varint::MAX_VAR_LEN_64;
use crate::codec::varint::decode_uvarint64;
use crate::codec::varint::decode_varint64;
use crate::codec::varint::encode_uvarint64;
use crate::codec::varint::encode_varint64;
use crate::codec::varint::write_uvarint64_to_buf;
use crate::error::Error;
use crate::uddsketch::MAX_COLLAPSES;
use crate::uddsketch::MAX_MAX_BUCKETS;
use crate::uddsketch::MIN_ALPHA;
use crate::uddsketch::MIN_MAX_BUCKETS;
use crate::uddsketch::mapping::Mapping;
use crate::uddsketch::sketch::UddSketch;
use crate::uddsketch::store::Bucket;
use crate::uddsketch::store::BucketStore;

const SERIAL_VERSION: u8 = 1;
const COMPRESSED_SERIAL_VERSION: u8 = 2;
const BLOCK_SIZE: usize = 32;
const VARINT_BLOCK: u8 = 0xff;
const PREAMBLE_LONGS_EMPTY: u8 = 2;
const PREAMBLE_LONGS_NON_EMPTY: u8 = 4;

const FLAG_HAS_COLLAPSES: u8 = 1 << 0;
const FLAG_HAS_ZERO: u8 = 1 << 1;
const FLAGS_IS_EMPTY: u8 = 1 << 2;
const FLAG_HAS_NEG: u8 = 1 << 3;
const FLAG_HAS_POS: u8 = 1 << 4;
const FLAG_NEG_UNIT_WEIGHT: u8 = 1 << 5;
const FLAG_POS_UNIT_WEIGHT: u8 = 1 << 6;
const SUPPORTED_FLAGS: u8 = FLAG_HAS_COLLAPSES
    | FLAG_HAS_ZERO
    | FLAGS_IS_EMPTY
    | FLAG_HAS_NEG
    | FLAG_HAS_POS
    | FLAG_NEG_UNIT_WEIGHT
    | FLAG_POS_UNIT_WEIGHT;

const RUN_CHUNK_BYTES: usize = 256;

// Version 2 keeps the version 1 header and unit-weight runs. In a weighted run, the
// first bucket and any short tail still use varints. Each full block in between
// starts with the bit widths of the key gaps and counts, or 0xff for varints.
pub fn serialize_sketch(sketch: &UddSketch, compressed: bool) -> Vec<u8> {
    if sketch.is_empty() {
        let mut bytes = BytesWriter::with_capacity(16);
        bytes.write_u8(PREAMBLE_LONGS_EMPTY);
        bytes.write_u8(SERIAL_VERSION);
        bytes.write_u8(Family::UDDSKETCH.id);
        bytes.write_u8(FLAGS_IS_EMPTY);
        bytes.write_u32_le(sketch.max_buckets());
        bytes.write_f64_le(sketch.initial_alpha());
        return bytes.into_bytes();
    }

    let neg = sketch.neg_store();
    let pos = sketch.pos_store();
    let neg_unit = !neg.is_empty() && neg.total_weight() == neg.len() as u64;
    let pos_unit = !pos.is_empty() && pos.total_weight() == pos.len() as u64;
    let compressed = compressed
        && ((!neg_unit && neg.len() > BLOCK_SIZE) || (!pos_unit && pos.len() > BLOCK_SIZE));
    let mut flags = 0;
    if sketch.num_collapses() > 0 {
        flags |= FLAG_HAS_COLLAPSES;
    }
    if sketch.zero_weight() > 0 {
        flags |= FLAG_HAS_ZERO;
    }
    if !neg.is_empty() {
        flags |= FLAG_HAS_NEG;
    }
    if !pos.is_empty() {
        flags |= FLAG_HAS_POS;
    }
    if neg_unit {
        flags |= FLAG_NEG_UNIT_WEIGHT;
    }
    if pos_unit {
        flags |= FLAG_POS_UNIT_WEIGHT;
    }

    // Reserve one byte per packed bucket. Sparse or heavily weighted runs can grow.
    let mut bytes = BytesWriter::with_capacity(
        32 + 16
            + neg.len() * if compressed || neg_unit { 1 } else { 2 }
            + pos.len() * if compressed || pos_unit { 1 } else { 2 },
    );
    bytes.write_u8(PREAMBLE_LONGS_NON_EMPTY);
    bytes.write_u8(if compressed {
        COMPRESSED_SERIAL_VERSION
    } else {
        SERIAL_VERSION
    });
    bytes.write_u8(Family::UDDSKETCH.id);
    bytes.write_u8(flags);
    bytes.write_u32_le(sketch.max_buckets());
    bytes.write_f64_le(sketch.initial_alpha());
    bytes.write_f64_le(sketch.min_value().unwrap());
    bytes.write_f64_le(sketch.max_value().unwrap());

    if flags & FLAG_HAS_COLLAPSES != 0 {
        bytes.write_u8(sketch.num_collapses());
    }
    if flags & FLAG_HAS_ZERO != 0 {
        encode_uvarint64(&mut bytes, sketch.zero_weight());
    }
    for (store, unit) in [(neg, neg_unit), (pos, pos_unit)] {
        if store.is_empty() {
            continue;
        }
        encode_bucket_run(&mut bytes, store.sorted_buckets(), unit, compressed);
    }
    bytes.into_bytes()
}

/// Deserializes a `UDDSKETCH` image from `bytes`, enforcing header, flag, DoS budget, bucket
/// key/weight, extrema, and pre-collapse reachability invariants.
pub fn deserialize_sketch(cursor: &mut BytesReader<'_>) -> Result<UddSketch, Error> {
    let preamble_longs = cursor
        .read_u8()
        .map_err(insufficient_data("preamble_longs"))?;
    let serial_version = cursor
        .read_u8()
        .map_err(insufficient_data("serial_version"))?;
    let family_id = cursor.read_u8().map_err(insufficient_data("family_id"))?;
    let flags = cursor.read_u8().map_err(insufficient_data("flags"))?;
    let max_buckets = cursor
        .read_u32_le()
        .map_err(insufficient_data("max_buckets"))?;
    let initial_alpha = cursor
        .read_f64_le()
        .map_err(insufficient_data("initial_alpha"))?;

    Family::UDDSKETCH.validate_id(family_id)?;
    let compressed = match serial_version {
        SERIAL_VERSION => false,
        COMPRESSED_SERIAL_VERSION => true,
        _ => {
            return Err(Error::deserial(format!(
                "unsupported UDDSketch serial version {serial_version}"
            )));
        }
    };

    if (flags & !SUPPORTED_FLAGS) != 0 {
        return Err(Error::deserial(format!(
            "unsupported UDDSketch flags: {flags:#x}"
        )));
    }
    let is_empty = (flags & FLAGS_IS_EMPTY) != 0;
    let expected_preamble_longs = if is_empty {
        PREAMBLE_LONGS_EMPTY
    } else {
        PREAMBLE_LONGS_NON_EMPTY
    };
    if preamble_longs != expected_preamble_longs {
        return Err(Error::invalid_preamble_longs(
            &[expected_preamble_longs],
            preamble_longs,
        ));
    }

    if !(MIN_MAX_BUCKETS..=MAX_MAX_BUCKETS).contains(&max_buckets) {
        return Err(Error::deserial(format!(
            "max_buckets must be in [{MIN_MAX_BUCKETS}, {MAX_MAX_BUCKETS}], got {max_buckets}"
        )));
    }
    if !(MIN_ALPHA..1.0).contains(&initial_alpha) {
        return Err(Error::deserial(format!(
            "initial_alpha must be in [{MIN_ALPHA}, 1.0), got {initial_alpha}"
        )));
    }

    let mapping = Mapping::new(initial_alpha);

    if is_empty {
        if compressed || flags != FLAGS_IS_EMPTY {
            return Err(Error::deserial("invalid empty UDDSketch header"));
        }
        return Ok(UddSketch::from_parts(
            max_buckets,
            mapping,
            0,
            0,
            0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            BucketStore::default(),
            BucketStore::default(),
        ));
    }

    let has_collapses = flags & FLAG_HAS_COLLAPSES != 0;
    let has_zero = flags & FLAG_HAS_ZERO != 0;
    let has_neg = flags & FLAG_HAS_NEG != 0;
    let has_pos = flags & FLAG_HAS_POS != 0;
    let neg_unit = flags & FLAG_NEG_UNIT_WEIGHT != 0;
    let pos_unit = flags & FLAG_POS_UNIT_WEIGHT != 0;
    if (neg_unit && !has_neg) || (pos_unit && !has_pos) {
        return Err(Error::deserial("unit weight flag requires a bucket run"));
    }
    if !has_zero && !has_neg && !has_pos {
        return Err(Error::deserial(
            "non-empty UDDSketch has no occupied buckets",
        ));
    }

    let min_value = cursor
        .read_f64_le()
        .map_err(insufficient_data("min_value"))?;
    let max_value = cursor
        .read_f64_le()
        .map_err(insufficient_data("max_value"))?;

    if !min_value.is_finite()
        || !max_value.is_finite()
        || min_value > max_value
        || min_value.to_bits() == (-0.0f64).to_bits()
        || max_value.to_bits() == (-0.0f64).to_bits()
    {
        return Err(Error::deserial("invalid UDDSketch extrema"));
    }

    let num_collapses = if has_collapses {
        let level = cursor
            .read_u8()
            .map_err(insufficient_data("num_collapses"))?;
        if level == 0 || level > MAX_COLLAPSES {
            return Err(Error::deserial(format!(
                "num_collapses must be in [1, {MAX_COLLAPSES}] when present, got {level}"
            )));
        }
        level
    } else {
        0
    };
    let zero_weight = if has_zero {
        let weight = decode_uvarint64(cursor, "zero_weight")?;
        if weight == 0 {
            return Err(Error::deserial("zero_weight must be positive when present"));
        }
        weight
    } else {
        0
    };

    let key_bounds = mapping.key_bounds(num_collapses);
    let budget = u64::from(max_buckets);
    let (neg_entries, neg_weight) = if has_neg {
        decode_bucket_run(cursor, budget, key_bounds, neg_unit, compressed)?
    } else {
        (Vec::new(), 0)
    };
    let (pos_entries, pos_weight) = if has_pos {
        let remaining = budget - neg_entries.len() as u64;
        decode_bucket_run(cursor, remaining, key_bounds, pos_unit, compressed)?
    } else {
        (Vec::new(), 0)
    };
    if compressed
        && (neg_unit || neg_entries.len() <= BLOCK_SIZE)
        && (pos_unit || pos_entries.len() <= BLOCK_SIZE)
    {
        return Err(Error::deserial(
            "compressed UDDSketch has no weighted blocks",
        ));
    }
    let total_buckets = (neg_entries.len() + pos_entries.len()) as u64;
    let min_collapsed_buckets = budget / 2 + 1;
    if num_collapses > 0 && total_buckets < min_collapsed_buckets {
        return Err(Error::deserial(format!(
            "UDDSketch with num_collapses={num_collapses} must retain at least {min_collapsed_buckets} buckets, got {total_buckets}"
        )));
    }

    let total_weight = neg_weight
        .checked_add(zero_weight)
        .and_then(|acc| acc.checked_add(pos_weight))
        .ok_or_else(|| Error::deserial("UDDSketch total weight overflow"))?;
    if total_weight == 0 {
        return Err(Error::deserial(
            "non-empty UDDSketch must have total_weight > 0",
        ));
    }
    if total_weight == 1 && min_value != max_value {
        return Err(Error::deserial(
            "single-item UDDSketch must have min_value == max_value",
        ));
    }

    // Validate that stream extrema fall in the outermost occupied buckets or zero bucket.
    if let Some(largest_neg) = neg_entries.last() {
        if !(min_value < 0.0 && mapping.key_at_level(-min_value, num_collapses) == largest_neg.key)
        {
            return Err(Error::deserial(
                "min_value does not match outermost negative bucket",
            ));
        }
    } else if zero_weight > 0 {
        if min_value != 0.0 {
            return Err(Error::deserial(
                "min_value must be 0.0 when zero is minimum",
            ));
        }
    } else if !(min_value > 0.0
        && mapping.key_at_level(min_value, num_collapses) == pos_entries[0].key)
    {
        return Err(Error::deserial(
            "min_value does not match innermost positive bucket",
        ));
    }

    if let Some(largest_pos) = pos_entries.last() {
        if !(max_value > 0.0 && mapping.key_at_level(max_value, num_collapses) == largest_pos.key) {
            return Err(Error::deserial(
                "max_value does not match outermost positive bucket",
            ));
        }
    } else if zero_weight > 0 {
        if max_value != 0.0 {
            return Err(Error::deserial(
                "max_value must be 0.0 when zero is maximum",
            ));
        }
    } else if !(max_value < 0.0
        && mapping.key_at_level(-max_value, num_collapses) == neg_entries[0].key)
    {
        return Err(Error::deserial(
            "max_value does not match innermost negative bucket",
        ));
    }

    if num_collapses > 0 {
        let prev_level = num_collapses - 1;
        let (prev_min_key, _) = mapping.key_bounds(prev_level);
        let neg_prev = if neg_entries.is_empty() {
            0
        } else {
            let neg_lo = if max_value < 0.0 {
                mapping.key_at_level(-max_value, prev_level)
            } else {
                prev_min_key
            };
            let neg_hi = mapping.key_at_level(-min_value, prev_level);
            count_reachable_prev_buckets(&neg_entries, neg_lo, neg_hi)
        };
        let pos_prev = if pos_entries.is_empty() {
            0
        } else {
            let pos_lo = if min_value > 0.0 {
                mapping.key_at_level(min_value, prev_level)
            } else {
                prev_min_key
            };
            let pos_hi = mapping.key_at_level(max_value, prev_level);
            count_reachable_prev_buckets(&pos_entries, pos_lo, pos_hi)
        };
        let max_prev_buckets = neg_prev + pos_prev;
        if max_prev_buckets <= budget {
            return Err(Error::deserial(format!(
                "UDDSketch with num_collapses={num_collapses} could have occupied at most {max_prev_buckets} buckets before its last collapse, within max_buckets={max_buckets}"
            )));
        }
    }

    Ok(UddSketch::from_parts(
        max_buckets,
        mapping,
        num_collapses,
        total_weight,
        zero_weight,
        min_value,
        max_value,
        BucketStore::from_sorted_unchecked(neg_entries, neg_weight),
        BucketStore::from_sorted_unchecked(pos_entries, pos_weight),
    ))
}

#[inline(always)]
fn push_uvarint64_chunked(chunk: &mut [u8; RUN_CHUNK_BYTES], pos: &mut usize, v: u64) {
    if v < 0x80 {
        chunk[*pos] = v as u8;
        *pos += 1;
    } else if v < 0x4000 {
        chunk[*pos] = (v as u8) | 0x80;
        chunk[*pos + 1] = (v >> 7) as u8;
        *pos += 2;
    } else {
        *pos += write_uvarint64_to_buf(&mut chunk[*pos..], v);
    }
}

fn encode_bucket_run(out: &mut BytesWriter, buckets: &[Bucket], unit: bool, compressed: bool) {
    encode_uvarint64(out, buckets.len() as u64);
    let first = buckets[0];
    encode_varint64(out, first.key);
    if unit {
        encode_varints::<true>(out, first.key, &buckets[1..]);
        return;
    }
    encode_uvarint64(out, first.count - 1);
    let mut prev_key = first.key;
    let mut rest = &buckets[1..];
    if compressed {
        while let Some((block, tail)) = rest.split_first_chunk::<BLOCK_SIZE>() {
            if !try_encode_block(out, prev_key, block) {
                out.write_u8(VARINT_BLOCK);
                encode_varints::<false>(out, prev_key, block);
            }
            prev_key = block[BLOCK_SIZE - 1].key;
            rest = tail;
        }
    }
    encode_varints::<false>(out, prev_key, rest);
}

fn encode_varints<const UNIT_WEIGHT: bool>(
    out: &mut BytesWriter,
    mut prev_key: i64,
    buckets: &[Bucket],
) {
    let mut chunk = [0u8; RUN_CHUNK_BYTES];
    let mut pos = 0;
    for bucket in buckets {
        if pos > RUN_CHUNK_BYTES - MAX_VAR_LEN_64 * 2 {
            out.write_slice(&chunk[..pos]);
            pos = 0;
        }
        let delta_m1 = (bucket.key as u64).wrapping_sub(prev_key as u64) - 1;
        push_uvarint64_chunked(&mut chunk, &mut pos, delta_m1);
        if !UNIT_WEIGHT {
            push_uvarint64_chunked(&mut chunk, &mut pos, bucket.count - 1);
        }
        prev_key = bucket.key;
    }
    if pos > 0 {
        out.write_slice(&chunk[..pos]);
    }
}

// The high nibble holds the bit width of delta - 1 and the low nibble that of count - 1.
// Each pair stores the count in its low bits. Pack the least significant pair first.
// Eight pairs of width w occupy exactly w bytes.
fn try_encode_block(out: &mut BytesWriter, base: i64, block: &[Bucket; BLOCK_SIZE]) -> bool {
    // OR gives the largest bit width without storing the deltas.
    let mut gaps = 0;
    let mut counts = 0;
    let mut prev = base;
    for bucket in block {
        gaps |= (bucket.key as u64).wrapping_sub(prev as u64) - 1;
        counts |= bucket.count - 1;
        prev = bucket.key;
    }
    let gap_bits = u64::BITS - gaps.leading_zeros();
    let count_bits = u64::BITS - counts.leading_zeros();
    let width = gap_bits + count_bits;
    // At 16 bits per pair, the block no longer beats two one-byte varints.
    if width > 15 {
        return false;
    }

    // The next group overwrites the unused high bytes of the preceding word.
    let mut buf = [0u8; BLOCK_SIZE * 2 + 16];
    buf[0] = ((gap_bits << 4) | count_bits) as u8;
    let mut used = 1;
    prev = base;
    for group in block.chunks_exact(8) {
        let mut word = 0u128;
        for (i, bucket) in group.iter().enumerate() {
            let gap = (bucket.key as u64).wrapping_sub(prev as u64) - 1;
            let pair = (gap << count_bits) | (bucket.count - 1);
            word |= u128::from(pair) << (i * width as usize);
            prev = bucket.key;
        }
        buf[used..used + 16].copy_from_slice(&word.to_le_bytes());
        used += width as usize;
    }
    out.write_slice(&buf[..used]);
    true
}

/// Decodes a run of strictly ascending buckets in `[min_key, max_key]` from `cursor` after checking
/// minimum byte bounds to prevent oversized preallocation.
fn decode_bucket_run(
    cursor: &mut BytesReader<'_>,
    remaining: u64,
    (min_key, max_key): (i64, i64),
    unit: bool,
    compressed: bool,
) -> Result<(Vec<Bucket>, u64), Error> {
    let len = decode_uvarint64(cursor, "bucket run length")?;
    if len == 0 || len > remaining {
        return Err(Error::deserial(format!(
            "invalid UDDSketch bucket run length {len} with {remaining} buckets remaining"
        )));
    }
    let len = usize::try_from(len)
        .map_err(|_| Error::deserial("bucket count exceeds platform usize::MAX"))?;
    // Each full block needs at least a tag. The first bucket and short tail use varints.
    let blocks = if compressed && !unit {
        (len - 1) / BLOCK_SIZE
    } else {
        0
    };
    let plain_buckets = len - blocks * BLOCK_SIZE;
    let min_bytes = blocks + plain_buckets * if unit { 1 } else { 2 };
    if cursor.len() < min_bytes {
        return Err(Error::insufficient_data_of(
            "UDDSketch buckets",
            format_args!("expected at least {min_bytes} bytes, got {}", cursor.len()),
        ));
    }

    let first_key = decode_varint64(cursor, "bucket key")?;
    if first_key < min_key || first_key > max_key {
        return Err(Error::deserial(format!(
            "UDDSketch bucket key {first_key} outside valid range [{min_key}, {max_key}]"
        )));
    }
    let first_count = if unit {
        1
    } else {
        decode_uvarint64(cursor, "bucket count")?
            .checked_add(1)
            .ok_or_else(|| Error::deserial("UDDSketch bucket count overflow"))?
    };
    let mut entries = Vec::with_capacity(len);
    entries.push(Bucket {
        key: first_key,
        count: first_count,
    });
    let mut total_weight = first_count;
    for _ in 0..blocks {
        let tag = cursor.read_u8()?;
        let weight = if tag == VARINT_BLOCK {
            let end = entries.len() + BLOCK_SIZE;
            decode_varints::<false>(cursor, &mut entries, end, max_key)?
        } else {
            decode_block(cursor, tag, &mut entries, max_key)?
        };
        total_weight = add_weight(total_weight, weight)?;
    }
    let tail_weight = if unit {
        decode_varints::<true>(cursor, &mut entries, len, max_key)?
    } else {
        decode_varints::<false>(cursor, &mut entries, len, max_key)?
    };
    Ok((entries, add_weight(total_weight, tail_weight)?))
}

fn add_weight(total: u64, weight: u64) -> Result<u64, Error> {
    total
        .checked_add(weight)
        .ok_or_else(|| Error::deserial("UDDSketch bucket weight overflow"))
}

fn decode_varints<const UNIT_WEIGHT: bool>(
    cursor: &mut BytesReader<'_>,
    entries: &mut Vec<Bucket>,
    end: usize,
    max_key: i64,
) -> Result<u64, Error> {
    let mut prev_key = entries.last().unwrap().key;
    let mut total_weight = 0;
    while entries.len() < end {
        let delta_m1 = decode_uvarint64(cursor, "bucket key delta")?;
        if delta_m1 >= (max_key as u64).wrapping_sub(prev_key as u64) {
            return Err(Error::deserial(
                "UDDSketch bucket key delta exceeds valid range",
            ));
        }
        let key = (prev_key as u64).wrapping_add(delta_m1).wrapping_add(1) as i64;
        let count = if UNIT_WEIGHT {
            1
        } else {
            decode_uvarint64(cursor, "bucket count")?
                .checked_add(1)
                .ok_or_else(|| Error::deserial("UDDSketch bucket count overflow"))?
        };
        total_weight = add_weight(total_weight, count)?;
        entries.push(Bucket { key, count });
        prev_key = key;
    }
    Ok(total_weight)
}

fn decode_block(
    cursor: &mut BytesReader<'_>,
    tag: u8,
    entries: &mut Vec<Bucket>,
    max_key: i64,
) -> Result<u64, Error> {
    let mut key = entries.last().unwrap().key;
    let count_bits = tag & 15;
    let width = (tag >> 4) + count_bits;
    if width > 15 {
        return Err(Error::deserial("invalid packed UDDSketch bucket widths"));
    }
    let pair_mask = (1u64 << width) - 1;
    let count_mask = (1u64 << count_bits) - 1;
    // Keys only increase. A block adds at most 32 * 2^15 to the previous
    // key or the weight, so checking the last key suffices.
    let mut weight = 0;
    let data = cursor.read_slice(width as usize * (BLOCK_SIZE / 8))?;
    // Padding lets the final pair use the same four-byte window as the rest.
    let mut buf = [0u8; BLOCK_SIZE * 2 + 3];
    buf[..data.len()].copy_from_slice(data);
    for i in 0..BLOCK_SIZE {
        let bit = i * width as usize;
        let start = bit / 8;
        let word = u32::from_le_bytes(buf[start..start + 4].try_into().unwrap());
        let pair = u64::from(word >> (bit % 8)) & pair_mask;
        key += (pair >> count_bits) as i64 + 1;
        let count = (pair & count_mask) + 1;
        entries.push(Bucket { key, count });
        weight += count;
    }
    if key > max_key {
        return Err(Error::deserial(
            "UDDSketch bucket key delta exceeds valid range",
        ));
    }
    Ok(weight)
}

fn count_reachable_prev_buckets(entries: &[Bucket], prev_min_key: i64, prev_max_key: i64) -> u64 {
    entries
        .iter()
        .map(|bucket| {
            let hi_child = bucket.key.saturating_mul(2);
            let lo_child = hi_child - 1;
            let reachable = u64::from((prev_min_key..=prev_max_key).contains(&lo_child))
                + u64::from((prev_min_key..=prev_max_key).contains(&hi_child));
            bucket.count.min(reachable)
        })
        .sum()
}
