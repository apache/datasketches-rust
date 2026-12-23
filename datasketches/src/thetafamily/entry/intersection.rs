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
use crate::hash::check_seed_hash;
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
        let table_without_entries = |table: &SketchHashTable<E>, retention_theta| {
            SketchHashTable::for_set_operation(
                0,
                0,
                retention_theta,
                table.seed(),
                table.seed_hash(),
            )
        };

        let (seed_hash, input_theta, input_ordered, input_num_retained) = match sketch.metadata() {
            ThetaFamilySketchMetadata::Empty => {
                if self.result_state != IntersectionResultState::Empty {
                    self.table = table_without_entries(&self.table, MAX_THETA);
                    self.result_state = IntersectionResultState::Empty;
                }
                return Ok(());
            }
            ThetaFamilySketchMetadata::NonEmpty {
                seed_hash,
                theta,
                ordered,
                num_retained,
            } => (seed_hash, theta, ordered, num_retained),
        };

        check_seed_hash(
            self.table.seed_hash(),
            seed_hash,
            "intersection update",
            ErrorKind::InvalidArgument,
        )?;

        if self.result_state == IntersectionResultState::Empty {
            return Ok(());
        }

        let result_theta = self.table.retention_theta().min(input_theta);

        if self.result_state == IntersectionResultState::NonEmpty && self.table.num_retained() == 0
        {
            self.table.set_retention_theta(result_theta);
            return Ok(());
        }

        if input_num_retained == 0 {
            self.table = table_without_entries(&self.table, result_theta);
            self.result_state = IntersectionResultState::NonEmpty;
            return Ok(());
        }

        // first update, copy incoming entries
        if self.result_state == IntersectionResultState::Uninitialized {
            let lg_size = SketchHashTable::<E>::lg_size_from_count_for_rebuild(
                input_num_retained,
                HASH_TABLE_REBUILD_THRESHOLD,
            );
            // The retained count is at least one here, so lg_size >= 1 and lg_size - 1 below
            // cannot underflow.
            debug_assert!(lg_size >= 1);
            let mut next_table = SketchHashTable::for_set_operation(
                lg_size,
                lg_size - 1,
                result_theta,
                self.table.seed(),
                self.table.seed_hash(),
            );
            for entry in sketch.entries() {
                let hash = entry.hash();
                if !next_table.upsert_entry(hash, |existing| match existing {
                    Some(_) => None,
                    None => Some(entry),
                }) {
                    return Err(Error::invalid_argument(
                        "Insert entries from sketch fail, possibly corrupted input sketch",
                    ));
                }
            }
            // Safety check.
            if next_table.num_retained() != input_num_retained {
                return Err(Error::invalid_argument(
                    "num entries mismatch, possibly corrupted input sketch",
                ));
            }
            self.table = next_table;
            self.result_state = IntersectionResultState::NonEmpty;
        } else {
            let max_matches = self.table.num_retained().min(input_num_retained);
            let mut matched_entries = Vec::with_capacity(max_matches);
            let mut count = 0;
            for entry in sketch.entries() {
                let hash = entry.hash();
                if hash < result_theta {
                    if let Some(existing) = self.table.entry(hash) {
                        if matched_entries.len() == max_matches {
                            return Err(Error::invalid_argument(
                                "max matches exceeded, possibly corrupted input sketch",
                            ));
                        }
                        let mut merged = existing.clone();
                        self.policy.merge(&mut merged, entry);
                        matched_entries.push(merged);
                    }
                } else if input_ordered {
                    break; // early stop for ordered sketches
                }
                count += 1;
            }
            // Safety check.
            if count > input_num_retained {
                return Err(Error::invalid_argument(
                    "more keys than expected, possibly corrupted input sketch",
                ));
            } else if !input_ordered && count < input_num_retained {
                return Err(Error::invalid_argument(
                    "fewer keys than expected, possibly corrupted input sketch",
                ));
            }
            if matched_entries.is_empty() {
                self.table = table_without_entries(&self.table, result_theta);
                if result_theta == MAX_THETA {
                    self.result_state = IntersectionResultState::Empty;
                }
            } else {
                let lg_size = SketchHashTable::<E>::lg_size_from_count_for_rebuild(
                    matched_entries.len(),
                    HASH_TABLE_REBUILD_THRESHOLD,
                );
                // matched_entries is non-empty here (the empty case is handled above), so
                // lg_size >= 1 and lg_size - 1 below cannot underflow.
                debug_assert!(lg_size >= 1);
                let mut next_table = SketchHashTable::for_set_operation(
                    lg_size,
                    lg_size - 1,
                    result_theta,
                    self.table.seed(),
                    self.table.seed_hash(),
                );
                for entry in matched_entries {
                    let hash = entry.hash();
                    if !next_table.upsert_entry(hash, |existing| match existing {
                        Some(_) => None,
                        None => Some(entry),
                    }) {
                        return Err(Error::invalid_argument(
                            "duplicate key, possibly corrupted input sketch",
                        ));
                    }
                }
                self.table = next_table;
            }
        }
        Ok(())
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
