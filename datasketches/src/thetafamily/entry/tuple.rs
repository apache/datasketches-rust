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

use std::borrow::Borrow;
use std::hash::Hash;
use std::num::NonZeroU64;

use crate::codec::BytesReader;
use crate::codec::BytesWriter;
use crate::codec::Value;
use crate::codec::assert::ensure_preamble_longs_in;
use crate::codec::assert::insufficient_data;
use crate::codec::family::Family;
use crate::error::Error;
use crate::error::ErrorKind;
use crate::hash::check_seed_hash;
use crate::hash::compute_seed_hash;
use crate::thetafamily::common::constants::FLAGS_IS_COMPACT;
use crate::thetafamily::common::constants::FLAGS_IS_EMPTY;
use crate::thetafamily::common::constants::FLAGS_IS_ORDERED;
use crate::thetafamily::common::constants::FLAGS_IS_READ_ONLY;
use crate::thetafamily::common::constants::MAX_THETA;
use crate::thetafamily::entry::SketchEntry;
use crate::thetafamily::entry::check_retained_hash;
use crate::thetafamily::entry::hash_table::SketchHashTable;
use crate::thetafamily::entry::read_count_and_theta;
use crate::thetafamily::entry::sketch_state::CompactSketchState;
use crate::thetafamily::entry::sketch_state::sort_niche_by_hash;

/// A retained entry in a Tuple sketch: a hash key together with its associated summary.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TupleEntry<S> {
    // Note that this field is stored as `NonZeroU64` (hash 0 is screened out before insertion),
    // so `Option<TupleEntry<S>>` keeps the niche and takes no more space than `TupleEntry<S>`
    // itself.
    hash: NonZeroU64,
    summary: S,
}

impl<S> TupleEntry<S> {
    /// Creates an entry from a hash known to be non-zero.
    ///
    /// # Panics
    ///
    /// Panics if `hash` is zero.
    pub(in crate::thetafamily) fn new(hash: u64, summary: S) -> Self {
        let hash = NonZeroU64::new(hash).expect("hash must be non-zero");
        Self { hash, summary }
    }

    /// Returns the hash used as this entry's key.
    #[inline]
    pub fn hash(&self) -> u64 {
        self.hash.get()
    }

    /// Returns the summary stored in this entry.
    pub fn summary(&self) -> &S {
        &self.summary
    }

    #[cfg(feature = "tuple")]
    pub(in crate::thetafamily) fn summary_mut(&mut self) -> &mut S {
        &mut self.summary
    }
}

/// Specific hash table for tuple sketch.
///
/// This is the Theta sketch hash table extended so that each retained key carries a user-defined
/// summary. Unlike the Theta hash table, when a key is inserted that already exists, the incoming
/// update is merged into the existing summary rather than discarded.
pub type TupleHashTable<S> = SketchHashTable<TupleEntry<S>>;

impl<S> SketchEntry for TupleEntry<S> {
    #[inline]
    fn hash(&self) -> u64 {
        self.hash.get()
    }

    fn sort_by_hash(entries: &mut Vec<Self>) {
        sort_niche_by_hash(entries);
    }
}

impl<S> TupleHashTable<S> {
    /// Applies the update only if the key passes theta screening. A new summary is initialized and
    /// updated before insertion, since insertion can immediately rebuild the table.
    pub fn update(
        &mut self,
        key: impl Hash,
        create_summary: impl FnOnce() -> S,
        apply_update: impl FnOnce(&mut S),
    ) {
        let hash = self.hash(key);
        self.upsert_entry(hash, |existing| match existing {
            Some(entry) => {
                apply_update(&mut entry.summary);
                None
            }
            None => {
                let mut summary = create_summary();
                apply_update(&mut summary);
                Some(TupleEntry::new(hash, summary))
            }
        });
    }

    /// Returns an iterator over retained entries.
    pub fn iter(&self) -> impl Iterator<Item = &TupleEntry<S>> + '_ {
        self.iter_entries()
    }
}

/// Current serial version written by this implementation.
const SERIAL_VERSION: u8 = 3;
/// Legacy serial version still accepted on read.
const SERIAL_VERSION_LEGACY: u8 = 1;

/// Current sketch-type byte written by this implementation.
const SKETCH_TYPE: u8 = 1;
/// Legacy sketch-type byte still accepted on read.
const SKETCH_TYPE_LEGACY: u8 = 5;

/// Canonical empty compact image, independent of the configured seed and summary type.
const EMPTY_SKETCH_BYTES: [u8; 8] = [1, 3, 9, 1, 0, 0x1e, 0, 0];

/// Mask selecting the examined bits of the first 8 bytes of a canonical empty serial-version-3
/// compact Tuple image.
///
/// Examined: `pre_longs = 1`, `serial_version = 3`, family `9`, `sketch_type = 1`, byte 4 unused
/// `0`; flags `READ_ONLY`, `EMPTY`, `COMPACT` set; the reserved, single-item, and high two flag
/// bits clear. The `ORDERED` flag and the seed hash are ignored.
///
/// These match DataSketches C++ `compact_tuple_sketch::EMPTY_SKETCH_MASK` and Java
/// `EmptyCompactSketch.EMPTY_SKETCH_MASK` (modulo the family and sketch-type bytes).
const EMPTY_SKETCH_MASK: u64 = 0x0000_EFFF_FFFF_FFFF;

/// Required values of the examined bits of a canonical empty serial-version-3 compact Tuple image.
/// See [`EMPTY_SKETCH_MASK`].
const EMPTY_SKETCH_TEST: u64 = 0x0000_0E00_0109_0301;

/// Serializes compact Tuple state whose retained entries are owned or borrowed.
pub fn serialize_compact_uncompressed<S, E>(compact_state: &CompactSketchState<E>) -> Vec<u8>
where
    S: Value,
    E: Borrow<TupleEntry<S>>,
{
    if compact_state.is_empty() {
        return EMPTY_SKETCH_BYTES.to_vec();
    }

    let retained_entries = compact_state.retained_entries();
    let is_estimation_mode = compact_state.is_estimation_mode();
    let pre_longs = compact_state.uncompressed_preamble_longs();
    let fixed_bytes = (usize::from(pre_longs) + retained_entries.len()) * 8;
    let mut bytes = BytesWriter::with_capacity_for::<S>(fixed_bytes, retained_entries.len());

    bytes.write_u8(pre_longs);
    bytes.write_u8(SERIAL_VERSION);
    bytes.write_u8(Family::TUPLE.id);
    bytes.write_u8(SKETCH_TYPE);
    bytes.write_u8(0); // unused

    let mut flags = FLAGS_IS_READ_ONLY | FLAGS_IS_COMPACT;
    if compact_state.is_ordered() {
        flags |= FLAGS_IS_ORDERED;
    }
    bytes.write_u8(flags);
    bytes.write_u16_le(compact_state.seed_hash());

    if pre_longs > 1 {
        bytes.write_u32_le(retained_entries.len() as u32);
        bytes.write_u32_le(0); // unused
    }
    if is_estimation_mode {
        bytes.write_u64_le(compact_state.theta());
    }

    for entry in retained_entries {
        let entry = entry.borrow();
        bytes.write_u64_le(entry.hash());
        entry.summary().encode(&mut bytes);
    }
    bytes.into_bytes()
}

pub fn deserialize_compact_tuple<S: Value>(
    cursor: &mut BytesReader<'_>,
    seed: u64,
) -> Result<CompactSketchState<TupleEntry<S>>, Error> {
    let expected_seed_hash = compute_seed_hash(seed, ErrorKind::InvalidData)?;
    // Read the full 8-byte preamble up front so the canonical-empty mask can examine it as a
    // single little-endian u64, matching DataSketches C++ `check_empty_v3` and Java
    // `EmptyCompactSketch`.
    let preamble = cursor
        .read_slice(8)
        .map_err(insufficient_data("preamble"))?;
    // `read_slice(8)` guarantees an 8-byte slice, so indexing is in bounds.
    let pre_longs = preamble[0];
    let ser_ver = preamble[1];
    let family_id = preamble[2];
    let sketch_type = preamble[3];
    // preamble[4] is the unused byte, validated by the canonical-empty mask for v3 images.
    let flags = preamble[5];
    let seed_hash = u16::from_le_bytes([preamble[6], preamble[7]]);

    Family::TUPLE.validate_id(family_id)?;
    ensure_preamble_longs_in(&[1, 2, 3], pre_longs)?;
    if ser_ver != SERIAL_VERSION && ser_ver != SERIAL_VERSION_LEGACY {
        return Err(Error::deserial(format!(
            "unsupported serial version: expected {} or {}, got {ser_ver}",
            SERIAL_VERSION, SERIAL_VERSION_LEGACY,
        )));
    }
    if sketch_type != SKETCH_TYPE && sketch_type != SKETCH_TYPE_LEGACY {
        return Err(Error::deserial(format!(
            "unsupported sketch type: expected {} or {}, got {sketch_type}",
            SKETCH_TYPE, SKETCH_TYPE_LEGACY,
        )));
    }

    let empty = (flags & FLAGS_IS_EMPTY) != 0;
    let ordered = (flags & FLAGS_IS_ORDERED) != 0;

    // The canonical empty compact Tuple image is the single-word preamble (pre_longs = 1).
    // For serial version 3 the entire preamble is checked against the canonical-empty mask
    // shared with DataSketches C++ (`check_empty_v3`) and Java (`checkEmptyPre0`): pre_longs,
    // serial version, family, sketch type, the unused byte 4, and the read-only/empty/compact
    // flags must match exactly; the reserved, single-item, and high two flag bits must be
    // clear; the ordered flag and the seed hash are ignored. Legacy serial-version-1 empty
    // images are not masked upstream and only need a single-word preamble here.
    if empty && pre_longs != 1 {
        return Err(Error::deserial(format!(
            "empty Tuple sketch must use the canonical single-word preamble (pre_longs = 1), got pre_longs = {pre_longs}"
        )));
    }
    if empty && ser_ver == SERIAL_VERSION {
        let pre0 = u64::from_le_bytes(preamble.try_into().expect("preamble is 8 bytes"));
        if (pre0 & EMPTY_SKETCH_MASK) != EMPTY_SKETCH_TEST {
            return Err(Error::deserial(format!(
                "empty Tuple sketch preamble does not match the canonical-empty mask: 0x{pre0:016x}"
            )));
        }
    }

    if empty {
        return Ok(CompactSketchState::empty(expected_seed_hash));
    }
    check_seed_hash(
        expected_seed_hash,
        seed_hash,
        "deserialized CompactTupleSketch",
        ErrorKind::InvalidData,
    )?;

    let (num_entries, theta) = if pre_longs == 1 {
        (1, MAX_THETA)
    } else {
        read_count_and_theta(cursor, pre_longs)?
    };

    if ordered {
        read_entries::<S, true>(cursor, num_entries, theta, seed_hash)
    } else {
        read_entries::<S, false>(cursor, num_entries, theta, seed_hash)
    }
}

fn read_entries<S: Value, const ORDERED: bool>(
    cursor: &mut BytesReader<'_>,
    num_entries: usize,
    theta: u64,
    seed_hash: u16,
) -> Result<CompactSketchState<TupleEntry<S>>, Error> {
    // Every entry includes a hash, even if the summary encodes to zero bytes.
    if num_entries > cursor.len() / size_of::<u64>() {
        return Err(Error::deserial("insufficient data for Tuple entry hashes"));
    }
    let mut retained_entries =
        Vec::with_capacity(cursor.initial_capacity::<TupleEntry<S>>(num_entries));
    let mut lower_bound = 0;
    for _ in 0..num_entries {
        let hash = cursor
            .read_u64_le()
            .map_err(insufficient_data("entry_hash"))?;
        check_retained_hash(hash, lower_bound, theta)?;
        if ORDERED {
            lower_bound = hash;
        }
        let summary = S::decode(cursor)?;
        retained_entries.push(TupleEntry::new(hash, summary));
    }

    Ok(CompactSketchState::non_empty(
        retained_entries,
        theta,
        seed_hash,
        ORDERED,
    ))
}
