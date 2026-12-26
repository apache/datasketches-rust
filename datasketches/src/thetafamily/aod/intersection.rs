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

use crate::aod::ArrayOfNumbersSketchView;
use crate::aod::CompactArrayOfNumbersSketch;
use crate::aod::hash_table::AodHashTable;
use crate::aod::policy::ArrayOfNumbersValue;
use crate::aod::policy::check_num_values;
use crate::aod::policy::validate_num_values;
use crate::error::Error;
use crate::error::ErrorKind;
use crate::hash::DEFAULT_UPDATE_SEED;
use crate::hash::check_seed_hash;
use crate::hash::compute_seed_hash;
use crate::thetafamily::common::constants::MAX_THETA;

/// Stateful intersection operator for ArrayOfNumbers sketches.
///
/// The first successful [`update`](Self::update) initializes the result. For each shared key,
/// subsequent updates call `combine_values(existing, incoming)` to update `existing` in place. Both
/// slices have length `num_values`.
///
/// Use `ArrayOfNumbersIntersection<f64, Combine>` for `ArrayOfDoubles` intersections.
///
/// # Examples
///
/// ```
/// use datasketches::aod::ArrayOfNumbersIntersection;
/// use datasketches::aod::ArrayOfNumbersSketchBuilder;
///
/// let mut a = ArrayOfNumbersSketchBuilder::default().build::<f64>()?;
/// a.update("shared", [3.0])?;
/// let mut b = ArrayOfNumbersSketchBuilder::default().build::<f64>()?;
/// b.update("shared", [4.0])?;
///
/// let mut intersection = ArrayOfNumbersIntersection::new(1, |existing, incoming| {
///     existing[0] += incoming[0];
/// })?;
/// intersection.update(&a)?;
/// intersection.update(&b)?;
/// let result = intersection.to_sketch(true).unwrap();
/// assert_eq!(result.iter().next().unwrap().values(), &[7.0]);
/// # Ok::<(), datasketches::error::Error>(())
/// ```
#[doc(alias = "ArrayOfDoublesIntersection")]
#[derive(Clone)]
pub struct ArrayOfNumbersIntersection<T, Combine> {
    table: AodHashTable<T>,
    combine_values: Combine,
    result_state: AodIntersectionState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AodIntersectionState {
    Uninitialized,
    Empty,
    NonEmpty,
}

impl<T: ArrayOfNumbersValue, Combine> fmt::Debug for ArrayOfNumbersIntersection<T, Combine> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("ArrayOfNumbersIntersection");
        debug
            .field("seed_hash", &self.table.seed_hash())
            .field("num_values", &self.table.num_values())
            .field("has_result", &self.has_result());
        match self.result_state {
            AodIntersectionState::Uninitialized => {}
            AodIntersectionState::Empty => {
                debug
                    .field("is_empty", &true)
                    .field("theta64", &MAX_THETA)
                    .field("num_retained", &0usize);
            }
            AodIntersectionState::NonEmpty => {
                debug
                    .field("is_empty", &false)
                    .field("theta64", &self.table.retention_theta())
                    .field("num_retained", &self.table.num_retained());
            }
        }
        debug.finish()
    }
}

impl<T, Combine> ArrayOfNumbersIntersection<T, Combine>
where
    T: ArrayOfNumbersValue,
    Combine: Fn(&mut [T], &[T]),
{
    /// Creates an intersection operator with the default seed and the given configuration.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if `num_values` is zero.
    pub fn new(num_values: u8, combine_values: Combine) -> Result<Self, Error> {
        Self::with_seed(num_values, combine_values, DEFAULT_UPDATE_SEED)
    }

    /// Creates an intersection operator with the given configuration and `seed`.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if `num_values` is zero or the computed seed hash is zero.
    pub fn with_seed(num_values: u8, combine_values: Combine, seed: u64) -> Result<Self, Error> {
        validate_num_values(num_values)?;
        let seed_hash = compute_seed_hash(seed, ErrorKind::InvalidArgument)?;
        Ok(Self {
            table: AodHashTable::for_intersection(0, MAX_THETA, seed, seed_hash, num_values),
            combine_values,
            result_state: AodIntersectionState::Uninitialized,
        })
    }

    /// Updates the intersection with a mutable or compact sketch.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` without modifying the intersection if `sketch` has a different
    /// `num_values`, a non-empty `sketch` has a different seed hash, or the input appears
    /// corrupted.
    pub fn update<'a>(
        &mut self,
        sketch: impl Into<ArrayOfNumbersSketchView<'a, T>>,
    ) -> Result<(), Error> {
        let sketch = sketch.into();
        let num_values = self.table.num_values();
        let seed_hash = self.table.seed_hash();
        check_num_values(
            num_values,
            usize::from(sketch.num_values()),
            "intersection update",
        )?;
        if !sketch.is_empty() {
            check_seed_hash(
                seed_hash,
                sketch.seed_hash(),
                "ArrayOfNumbers intersection input",
                ErrorKind::InvalidArgument,
            )?;
        }
        if self.result_state == AodIntersectionState::Empty {
            return Ok(());
        }

        let seed = self.table.seed();
        let new_table = |count, theta| {
            AodHashTable::for_intersection(count, theta, seed, seed_hash, num_values)
        };
        if sketch.is_empty() {
            self.table = new_table(0, MAX_THETA);
            self.result_state = AodIntersectionState::Empty;
            return Ok(());
        }

        let result_theta = self.table.retention_theta().min(sketch.theta64());
        if self.result_state == AodIntersectionState::NonEmpty && self.table.num_retained() == 0 {
            self.table.set_retention_theta(result_theta);
            return Ok(());
        }

        if self.result_state == AodIntersectionState::Uninitialized || sketch.num_retained() == 0 {
            let mut next_table = new_table(sketch.num_retained(), result_theta);
            for entry in sketch.iter() {
                next_table.insert_unique(entry.hash(), entry.values())?;
            }
            self.table = next_table;
            self.result_state = AodIntersectionState::NonEmpty;
            return Ok(());
        }

        // Borrow the matching rows until we know how large to make the result table.
        // This avoids staging a second copy of every matched summary.
        let mut matches = Vec::new();
        for entry in sketch.iter() {
            let hash = entry.hash();
            if hash >= result_theta {
                if sketch.is_ordered() {
                    break;
                }
                continue;
            }
            if let Some(slot) = self.table.find_occupied_slot(hash) {
                matches.push((slot, entry));
            }
        }

        let mut next_table = new_table(matches.len(), result_theta);
        for (slot, entry) in matches {
            let existing = self.table.slots().slot_values(slot);
            let dst = next_table.insert_unique(entry.hash(), existing)?;
            (self.combine_values)(dst, entry.values());
        }
        self.table = next_table;
        if self.table.num_retained() == 0 && result_theta == MAX_THETA {
            self.result_state = AodIntersectionState::Empty;
        }
        Ok(())
    }
}

impl<T: ArrayOfNumbersValue, Combine> ArrayOfNumbersIntersection<T, Combine> {
    /// Returns `true` after the first successful [`update`](Self::update).
    pub fn has_result(&self) -> bool {
        self.result_state != AodIntersectionState::Uninitialized
    }

    /// Returns an estimate of heap memory usage in bytes.
    pub fn estimated_size(&self) -> usize {
        self.table.estimated_size()
    }

    /// Returns the current intersection as a compact sketch.
    ///
    /// Returns `None` until the first successful [`update`](Self::update). After that, returns
    /// `Some` even when the intersection is empty. If `ordered` is `true`, retained entries are
    /// sorted ascending by hash.
    pub fn to_sketch(&self, ordered: bool) -> Option<CompactArrayOfNumbersSketch<T>> {
        match self.result_state {
            AodIntersectionState::Uninitialized => None,
            AodIntersectionState::Empty => Some(CompactArrayOfNumbersSketch::empty(
                self.table.seed_hash(),
                self.table.num_values(),
            )),
            AodIntersectionState::NonEmpty => Some(self.table.to_non_empty_compact(ordered)),
        }
    }
}
