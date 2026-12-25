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

//! Per-entry (Array-of-Structs) traits and state machines shared by Theta and Tuple sketches.

use crate::codec::BytesReader;
use crate::codec::assert::insufficient_data;
use crate::error::Error;
use crate::error::ErrorKind;
use crate::hash::check_seed_hash;
use crate::thetafamily::common::constants::MAX_THETA;
use crate::thetafamily::entry::hash_table::SketchHashTable;
use crate::thetafamily::entry::sketch_state::ThetaFamilySketchMetadata;
use crate::thetafamily::entry::sketch_state::sort_copy_by_hash;

pub mod a_not_b;
pub mod hash_table;
pub mod intersection;
pub mod jaccard_similarity;
pub mod sketch_state;
pub mod union;

pub fn read_theta(cursor: &mut BytesReader<'_>) -> Result<u64, Error> {
    let theta = cursor.read_u64_le().map_err(insufficient_data("theta"))?;
    if !(1..=MAX_THETA).contains(&theta) {
        return Err(Error::deserial(format!(
            "corrupted: theta must be in [1, {MAX_THETA}], got {theta}"
        )));
    }
    Ok(theta)
}

/// Reads the remaining words of a two- or three-word uncompressed preamble.
pub fn read_count_and_theta(
    cursor: &mut BytesReader<'_>,
    pre_longs: u8,
) -> Result<(usize, u64), Error> {
    let count = cursor
        .read_u32_le()
        .map_err(insufficient_data("num_entries"))? as usize;
    cursor
        .read_u32_le()
        .map_err(insufficient_data("<unused_u32>"))?;
    let theta = if pre_longs == 3 {
        read_theta(cursor)?
    } else {
        MAX_THETA
    };
    Ok((count, theta))
}

/// The exclusive lower bound is zero for unordered images and the preceding hash for ordered ones.
#[inline]
pub fn check_retained_hash(hash: u64, lower_bound: u64, theta: u64) -> Result<(), Error> {
    if hash <= lower_bound || hash >= theta {
        return Err(Error::deserial("corrupted: invalid retained hash value"));
    }
    Ok(())
}

/// Minimal entry behavior required by the shared hash table, compaction, and set operations.
pub trait SketchEntry: Sized {
    fn hash(&self) -> u64;

    fn sort_by_hash(entries: &mut Vec<Self>);
}

impl SketchEntry for u64 {
    #[inline]
    fn hash(&self) -> u64 {
        *self
    }

    fn sort_by_hash(entries: &mut Vec<Self>) {
        sort_copy_by_hash(entries);
    }
}

impl<E: SketchEntry> SketchEntry for &E {
    #[inline]
    fn hash(&self) -> u64 {
        E::hash(self)
    }

    fn sort_by_hash(entries: &mut Vec<Self>) {
        sort_copy_by_hash(entries);
    }
}

/// A view can yield owned keys or borrowed entries without cloning their summaries.
pub trait SketchView: Copy {
    type Entry: SketchEntry;

    fn metadata(self) -> ThetaFamilySketchMetadata;

    fn checked_metadata(
        self,
        expected: u16,
        name: &'static str,
    ) -> Result<ThetaFamilySketchMetadata, Error> {
        let metadata = self.metadata();
        if let ThetaFamilySketchMetadata::NonEmpty { seed_hash, .. } = metadata {
            check_seed_hash(expected, seed_hash, name, ErrorKind::InvalidArgument)?;
        }
        Ok(metadata)
    }

    fn entries(self) -> impl Iterator<Item = Self::Entry>;

    fn hashes(self) -> impl Iterator<Item = u64> {
        self.entries().map(|entry| entry.hash())
    }

    /// Returns the backing hash table when this sketch stores entries in one.
    fn hash_table(&self) -> Option<&SketchHashTable<impl SketchEntry>>;
}

/// Projects a sketch onto its hashes for set operations that ignore summaries.
#[derive(Clone, Copy)]
pub struct HashView<S>(pub S);

impl<S: SketchView> SketchView for HashView<S> {
    type Entry = u64;

    fn metadata(self) -> ThetaFamilySketchMetadata {
        self.0.metadata()
    }

    fn entries(self) -> impl Iterator<Item = u64> {
        self.0.hashes()
    }

    fn hash_table(&self) -> Option<&SketchHashTable<impl SketchEntry>> {
        self.0.hash_table()
    }
}
