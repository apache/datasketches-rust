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
use std::fmt;
use std::mem::needs_drop;

use crate::common::ResizeFactor;
use crate::error::Error;
use crate::thetafamily::common::constants::MAX_THETA;
use crate::thetafamily::entry::SketchEntry;
use crate::thetafamily::entry::SketchView;
use crate::thetafamily::entry::hash_table::SketchHashTable;
use crate::thetafamily::entry::sketch_state::CompactSketchState;
use crate::thetafamily::entry::sketch_state::ThetaFamilySketchMetadata;

/// Shared state for Theta and Tuple unions.
#[derive(Debug, Clone)]
pub struct UnionState<E> {
    table: SketchHashTable<E>,
    // None until the union receives a non-empty input sketch.
    result_theta: Option<u64>,
}

impl<E: SketchEntry> UnionState<E> {
    pub fn new(
        lg_k: u8,
        resize_factor: ResizeFactor,
        sampling_probability: f32,
        seed: u64,
    ) -> Result<Self, Error> {
        let table = SketchHashTable::new(lg_k, resize_factor, sampling_probability, seed)?;
        Ok(Self {
            result_theta: None,
            table,
        })
    }

    /// Incorporate a sketch into the union.
    pub fn update<S, Merge>(&mut self, sketch: S, merge: Merge) -> Result<(), Error>
    where
        S: SketchView<Entry = E>,
        Merge: Fn(&mut E, &E),
        E: Clone,
    {
        let ThetaFamilySketchMetadata::NonEmpty { theta, ordered, .. } =
            sketch.checked_metadata(self.table.seed_hash(), "union update")?
        else {
            return Ok(());
        };

        let current_theta = self.result_theta.unwrap_or(self.table.retention_theta());
        let result_theta = current_theta.min(theta);
        self.result_theta = Some(result_theta);

        for entry in sketch.entries() {
            let entry = entry.borrow();
            let hash = entry.hash();
            if hash < result_theta && hash < self.table.retention_theta() {
                self.table.upsert_entry(hash, |existing| match existing {
                    Some(existing) => {
                        merge(existing, entry);
                        None
                    }
                    None => Some(entry.clone()),
                });
            } else if ordered {
                break;
            }
        }
        self.result_theta = Some(result_theta.min(self.table.retention_theta()));

        Ok(())
    }

    /// Returns the union as canonical compact-sketch state.
    pub fn to_compact_sketch_state(&self, ordered: bool) -> CompactSketchState<E>
    where
        E: Clone,
    {
        let Some(theta) = self.result_theta else {
            return CompactSketchState::empty(self.table.seed_hash());
        };

        // Drop glue is a hint that cloning may allocate. For scalar summaries, copying
        // entries directly is cheaper than building a second buffer of references.
        if needs_drop::<E>() && self.table.num_retained() > self.nominal_size() {
            let selected = self.to_borrowed_compact_sketch_state(false);
            let entries = selected
                .retained_entries()
                .iter()
                .copied()
                .cloned()
                .collect();
            return CompactSketchState::compact(
                entries,
                selected.theta(),
                self.table.seed_hash(),
                false,
                ordered,
            );
        }

        let entries = if theta >= self.table.retention_theta() {
            self.table.iter_entries().cloned().collect()
        } else {
            self.table
                .iter_entries()
                .filter(|&ent| ent.hash() < theta)
                .cloned()
                .collect()
        };

        self.finish_compaction(entries, theta, ordered)
    }

    /// Returns the union as canonical compact hash state.
    #[cfg(feature = "theta")]
    pub fn to_compact_hash_state(&self, ordered: bool) -> CompactSketchState<u64> {
        let Some(theta) = self.result_theta else {
            return CompactSketchState::empty(self.table.seed_hash());
        };
        let hashes = if theta >= self.table.retention_theta() {
            self.table.retained_hashes()
        } else {
            self.table
                .iter_entries()
                .map(SketchEntry::hash)
                .filter(|&hash| hash < theta)
                .collect()
        };
        self.finish_compaction(hashes, theta, ordered)
    }

    /// Returns the union as canonical compact-sketch state that borrows the retained entries.
    pub fn to_borrowed_compact_sketch_state(&self, ordered: bool) -> CompactSketchState<&E> {
        let Some(theta) = self.result_theta else {
            return CompactSketchState::empty(self.table.seed_hash());
        };

        let entries = if theta >= self.table.retention_theta() {
            self.table.iter_entries().collect()
        } else {
            self.table
                .iter_entries()
                .filter(|ent| ent.hash() < theta)
                .collect()
        };

        self.finish_compaction(entries, theta, ordered)
    }

    fn nominal_size(&self) -> usize {
        1usize << self.table.lg_nom_size()
    }

    fn finish_compaction<T: SketchEntry>(
        &self,
        mut retained_entries: Vec<T>,
        result_theta: u64,
        ordered: bool,
    ) -> CompactSketchState<T> {
        let mut theta = result_theta.min(self.table.retention_theta());
        let nominal_num = self.nominal_size();
        if retained_entries.len() > nominal_num {
            let (_, kth, _) =
                retained_entries.select_nth_unstable_by_key(nominal_num, SketchEntry::hash);
            theta = kth.hash();
            retained_entries.truncate(nominal_num);
        }

        CompactSketchState::compact(
            retained_entries,
            theta,
            self.table.seed_hash(),
            false,
            ordered,
        )
    }

    /// Reset the union to its initial state.
    pub fn reset(&mut self) {
        self.table.reset();
        self.result_theta = None;
    }

    /// Returns an estimate of memory usage in bytes.
    pub fn estimated_size(&self) -> usize {
        self.table.estimated_size()
    }

    /// Iterates over the retained entries by reference.
    #[cfg(feature = "aos")]
    pub fn iter_entries(&self) -> impl Iterator<Item = &E> {
        self.table.iter_entries()
    }

    /// Formats a concise diagnostic summary for Theta-family union operators.
    pub fn fmt_debug(&self, f: &mut fmt::Formatter<'_>, name: &str) -> fmt::Result {
        let is_empty = self.result_theta.is_none();
        let union_theta = self
            .result_theta
            .map_or(MAX_THETA, |theta| theta.min(self.table.retention_theta()));
        let num_retained = match self.result_theta {
            None => 0,
            Some(theta) if theta >= self.table.retention_theta() => self.table.num_retained(),
            Some(theta) => self
                .table
                .iter_entries()
                .filter(|entry| entry.hash() < theta)
                .count(),
        };
        f.debug_struct(name)
            .field("lg_k", &self.table.lg_nom_size())
            .field("seed_hash", &self.table.seed_hash())
            .field("is_empty", &is_empty)
            .field("union_theta", &union_theta)
            .field("num_retained", &num_retained)
            .finish()
    }
}
