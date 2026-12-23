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

use std::fmt;

use crate::error::Error;
use crate::error::ErrorKind;
use crate::hash::compute_seed_hash;
use crate::thetafamily::common::constants::HASH_TABLE_REBUILD_THRESHOLD;
use crate::thetafamily::common::constants::MAX_THETA;
use crate::thetafamily::entry::EntrySketch;
use crate::thetafamily::entry::SketchEntry;
use crate::thetafamily::entry::hash_table::SketchHashTable;
use crate::thetafamily::entry::sketch_state::CompactSketchState;
use crate::thetafamily::entry::sketch_state::ThetaFamilySketchMetadata;

/// Merges an incoming entry into an existing entry with the same hash.
///
/// For plain Theta entries there is nothing to merge (the entry is only a hash); tuple entries
/// combine their summaries.
pub trait IntersectionMergePolicy<E> {
    fn merge(&self, existing: &mut E, incoming: E);
}

/// Generic state machine shared by Theta and Tuple intersections.
///
/// `E` is the retained entry type. `P` defines how equal-hash entries are combined; it is only
/// exercised for keys present in both the running intersection and the incoming sketch.
#[derive(Debug)]
pub struct IntersectionState<E, P> {
    table: SketchHashTable<E>,
    policy: P,
    result_state: IntersectionResultState,
}

impl<E, P> Clone for IntersectionState<E, P>
where
    E: Clone,
    P: Clone,
{
    fn clone(&self) -> Self {
        Self {
            table: self.table.clone(),
            policy: self.policy.clone(),
            result_state: self.result_state,
        }
    }
}

/// State of the value currently represented by an intersection operator.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum IntersectionResultState {
    Uninitialized,
    Empty,
    NonEmpty,
}

impl<E, P> IntersectionState<E, P>
where
    E: SketchEntry,
{
    /// Creates a new intersection operator for the given `seed` and entry-merge `policy`.
    pub fn new(seed: u64, policy: P) -> Result<Self, Error> {
        let seed_hash = compute_seed_hash(seed, ErrorKind::InvalidArgument)?;
        Ok(Self {
            result_state: IntersectionResultState::Uninitialized,
            table: SketchHashTable::for_set_operation(0, 0, MAX_THETA, seed, seed_hash),
            policy,
        })
    }

    /// Updates the intersection with a given sketch.
    ///
    /// The intersection can be viewed as starting from the "universe" set, and every update
    /// reduces the current set to the keys it shares with `sketch`.
    pub fn update<S>(&mut self, sketch: S) -> Result<(), Error>
    where
        S: EntrySketch<Entry = E>,
        E: Clone,
        P: IntersectionMergePolicy<E>,
    {
        let metadata = sketch.checked_metadata(self.table.seed_hash(), "intersection update")?;
        if self.result_state == IntersectionResultState::Empty {
            return Ok(());
        }

        let empty_table = |theta| {
            SketchHashTable::for_set_operation(
                0,
                0,
                theta,
                self.table.seed(),
                self.table.seed_hash(),
            )
        };
        let ThetaFamilySketchMetadata::NonEmpty {
            theta,
            ordered,
            num_retained,
            ..
        } = metadata
        else {
            self.table = empty_table(MAX_THETA);
            self.result_state = IntersectionResultState::Empty;
            return Ok(());
        };

        let theta = self.table.retention_theta().min(theta);
        if self.result_state == IntersectionResultState::NonEmpty && self.table.num_retained() == 0
        {
            self.table.set_retention_theta(theta);
            return Ok(());
        }

        if num_retained == 0 {
            self.table = empty_table(theta);
            self.result_state = IntersectionResultState::NonEmpty;
            return Ok(());
        }

        if self.result_state == IntersectionResultState::Uninitialized {
            self.table = self.build_table(theta, num_retained, sketch.entries())?;
            self.result_state = IntersectionResultState::NonEmpty;
            return Ok(());
        }

        let max_matches = self.table.num_retained().min(num_retained);
        let mut matches = Vec::with_capacity(max_matches);
        for entry in sketch.entries() {
            let hash = entry.hash();
            if hash >= theta {
                if ordered {
                    break;
                }
                continue;
            }
            if let Some(existing) = self.table.entry(hash) {
                // Repeated keys in an unordered input must not grow the buffer past the smaller
                // set.
                if matches.len() == max_matches {
                    return Err(Error::invalid_argument(
                        "duplicate hash in intersection input",
                    ));
                }
                let mut merged = existing.clone();
                self.policy.merge(&mut merged, entry);
                matches.push(merged);
            }
        }

        if matches.is_empty() {
            self.table = empty_table(theta);
            if theta == MAX_THETA {
                self.result_state = IntersectionResultState::Empty;
            }
        } else {
            self.table = self.build_table(theta, matches.len(), matches)?;
        }
        Ok(())
    }

    // An unordered image can contain duplicate hashes. Finish inserting before replacing the
    // result.
    fn build_table(
        &self,
        theta: u64,
        count: usize,
        entries: impl IntoIterator<Item = E>,
    ) -> Result<SketchHashTable<E>, Error> {
        let lg_size = SketchHashTable::<E>::lg_size_from_count_for_rebuild(
            count,
            HASH_TABLE_REBUILD_THRESHOLD,
        );
        let mut table = SketchHashTable::for_set_operation(
            lg_size,
            lg_size - 1,
            theta,
            self.table.seed(),
            self.table.seed_hash(),
        );
        for entry in entries {
            if !table.upsert_entry(entry.hash(), |existing| existing.is_none().then_some(entry)) {
                return Err(Error::invalid_argument(
                    "duplicate hash in intersection input",
                ));
            }
        }
        Ok(table)
    }

    /// Returns whether this operator has received at least one update.
    pub fn has_result(&self) -> bool {
        self.result_state != IntersectionResultState::Uninitialized
    }

    /// Returns an estimate of memory usage in bytes.
    pub fn estimated_size(&self) -> usize {
        size_of::<P>() + self.table.estimated_size()
    }

    /// Formats a concise diagnostic summary for Theta-family intersection operators.
    pub fn fmt_debug(&self, f: &mut fmt::Formatter<'_>, name: &str) -> fmt::Result {
        let mut debug = f.debug_struct(name);
        debug
            .field("seed_hash", &self.table.seed_hash())
            .field("has_result", &self.has_result());
        match self.result_state {
            IntersectionResultState::Uninitialized => {}
            IntersectionResultState::Empty => {
                debug
                    .field("is_empty", &true)
                    .field("theta64", &MAX_THETA)
                    .field("num_retained", &0usize);
            }
            IntersectionResultState::NonEmpty => {
                debug
                    .field("is_empty", &false)
                    .field("theta64", &self.table.retention_theta())
                    .field("num_retained", &self.table.num_retained());
            }
        }
        debug.finish()
    }

    /// Returns the current intersection as canonical compact-sketch state.
    pub fn to_compact_sketch_state(&self, ordered: bool) -> Option<CompactSketchState<E>>
    where
        E: Clone,
    {
        match self.result_state {
            IntersectionResultState::Uninitialized => None,
            IntersectionResultState::Empty => {
                Some(CompactSketchState::empty(self.table.seed_hash()))
            }
            IntersectionResultState::NonEmpty => {
                Some(self.table.to_non_empty_compact_state(ordered))
            }
        }
    }

    /// Returns the current intersection as canonical compact hash state.
    #[cfg(feature = "theta")]
    pub fn to_compact_hash_state(&self, ordered: bool) -> Option<CompactSketchState<u64>> {
        match self.result_state {
            IntersectionResultState::Uninitialized => None,
            IntersectionResultState::Empty => {
                Some(CompactSketchState::empty(self.table.seed_hash()))
            }
            IntersectionResultState::NonEmpty => {
                Some(self.table.to_non_empty_compact_hashes(ordered))
            }
        }
    }
}
