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

//! Frequent Distinct Tuples (FDT) built on top of [`ArrayOfStringsSketch`].
//!
//! Given a multiset of tuples with dimensions `{d1, d2, ..., dN}`, and a primary subset of `M < N`
//! dimensions, an FDT sketch identifies the combinations of `M` primary dimensions that have the
//! most frequent number of distinct combinations of the remaining `N - M` non-primary dimensions.
//!
//! Each update supplies one tuple, used both as the hashed key and as the retained summary. After
//! ingestion, [`FdtSketch::result`] or [`FdtSketch::result_with_sep`] group the retained entries by
//! their primary key and report per-group distinct-count estimates with binomial confidence
//! bounds.
//!
//! FDT shares the compact ArrayOfStrings binary format: it does not define its own wire format and
//! reuses [`ArrayOfStringsSketch`] for serialization, so any compact image produced by an
//! [`ArrayOfStringsSketch`] with matching configuration is also a valid FDT image and vice versa.
//!
//! # Cross-language compatibility
//!
//! `FdtSketch` matches DataSketches Java's `org.apache.datasketches.fdt.FdtSketch`. It updates the
//! underlying `ArrayOfStringsSketch` with the tuple as both key and summary, exactly as Java's
//! `FdtSketch.update(String[])` does, and computes the same primary-key grouping, estimates,
//! bounds, and relative standard error. The default primary-key separator is `|`.
//!
//! # Examples
//!
//! ```
//! use datasketches::aos::FdtSketch;
//!
//! let mut sketch = FdtSketch::new(8)?;
//! sketch.update(&["a", "1", "c"]);
//! sketch.update(&["a", "2", "c"]);
//! sketch.update(&["a", "1", "d"]);
//!
//! // Primary key on dimensions 0 and 2: "a|c" appears twice, "a|d" once.
//! let groups = sketch.result(&[0, 2], datasketches::common::NumStdDev::Two, 0)?;
//! assert_eq!(groups.len(), 2);
//! assert_eq!(groups[0].primary_key(), "a|c");
//! assert_eq!(groups[0].count(), 2);
//! assert_eq!(groups[1].primary_key(), "a|d");
//! assert_eq!(groups[1].count(), 1);
//! # Ok::<(), datasketches::error::Error>(())
//! ```

use std::collections::HashMap;
use std::fmt;

use crate::aos::ArrayOfStringsSketch;
use crate::aos::ArrayOfStringsSketchBuilder;
use crate::aos::CompactArrayOfStringsSketch;
use crate::aos::MAX_NUM_STRINGS;
use crate::common::NumStdDev;
use crate::error::Error;
use crate::hash::DEFAULT_UPDATE_SEED;
use crate::thetafamily::common;
use crate::thetafamily::common::constants::MAX_LG_K;
use crate::thetafamily::common::constants::MAX_THETA;

/// The default primary-key separator used by [`FdtSketch::result`].
pub(crate) const DEFAULT_SEP: char = '|';

/// Computes `lg_k` for a Frequent Distinct Tuples sketch from the requested `threshold` and
/// `rse`.
///
/// `threshold` is the fraction of the total distinct stream length that defines a "frequent"
/// tuple, in `(0.0, 1.0]`. `rse` is the maximum relative standard error for the estimate of the
/// distinct population of a reported tuple selected by a primary key at the threshold, and must be
/// positive and finite.
///
/// Matches DataSketches Java's `FdtSketch.computeLgK` and returns `InvalidArgument` when the
/// requested size would exceed the maximum supported `lg_k` (`26`).
pub(crate) fn compute_lg_k(threshold: f64, rse: f64) -> Result<u8, Error> {
    if !threshold.is_finite() || !rse.is_finite() {
        return Err(Error::invalid_argument("threshold and rse must be finite"));
    }
    if !(threshold > 0.0 && threshold <= 1.0) {
        return Err(Error::invalid_argument(format!(
            "threshold must be in (0.0, 1.0], got {threshold}"
        )));
    }
    if rse <= 0.0 {
        return Err(Error::invalid_argument(format!(
            "rse must be positive, got {rse}"
        )));
    }
    let v = (1.0 / (threshold * rse * rse)).ceil();
    let lg_k = (v.ln() / std::f64::consts::LN_2).ceil() as i64;
    if lg_k > i64::from(MAX_LG_K) {
        return Err(Error::invalid_argument(format!(
            "requested sketch size (lg_k = {lg_k}) exceeds the maximum of {MAX_LG_K}; \
             increase the threshold, the rse, or both"
        )));
    }
    Ok(lg_k.max(0) as u8)
}

/// A Frequent Distinct Tuples sketch.
///
/// `FdtSketch` wraps an [`ArrayOfStringsSketch`]. Each [`update`](Self::update) supplies a tuple
/// that is used both as the hashed key and as the retained summary. Query the grouped results with
/// [`result`](Self::result) or [`result_with_sep`](Self::result_with_sep).
///
/// # Cross-language compatibility
///
/// Matches DataSketches Java's `FdtSketch` and shares the compact ArrayOfStrings binary format;
/// see the module documentation for details.
///
/// # Examples
///
/// ```
/// use datasketches::aos::FdtSketch;
/// use datasketches::common::NumStdDev;
///
/// let mut sketch = FdtSketch::new(8)?;
/// sketch.update(&["ip-a", "user-1"]);
/// sketch.update(&["ip-a", "user-2"]);
/// sketch.update(&["ip-b", "user-1"]);
///
/// // Primary key on dimension 0 groups by IP address.
/// let groups = sketch.result(&[0], NumStdDev::One, 0)?;
/// assert_eq!(groups.len(), 2);
/// # Ok::<(), datasketches::error::Error>(())
/// ```
#[derive(Clone)]
pub struct FdtSketch {
    sketch: ArrayOfStringsSketch,
}

impl fmt::Debug for FdtSketch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FdtSketch")
            .field("lg_k", &self.sketch.lg_k())
            .field("seed_hash", &self.sketch.seed_hash())
            .field("is_empty", &self.sketch.is_empty())
            .field("is_estimation_mode", &self.sketch.is_estimation_mode())
            .field("num_retained", &self.sketch.num_retained())
            .field("theta64", &self.sketch.theta64())
            .field("estimate", &self.sketch.estimate())
            .finish()
    }
}

impl FdtSketch {
    /// Creates a Frequent Distinct Tuples sketch with the given `lg_k`.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if `lg_k` is outside `4..=26`.
    pub fn new(lg_k: u8) -> Result<Self, Error> {
        Self::with_seed(lg_k, DEFAULT_UPDATE_SEED)
    }

    /// Creates a Frequent Distinct Tuples sketch with a size determined by the given `threshold`
    /// and `rse`.
    ///
    /// `threshold` is the fraction of the total distinct stream length that defines a "frequent"
    /// tuple, in `(0.0, 1.0]`. `rse` is the maximum relative standard error for the estimate of
    /// the distinct population of a reported tuple selected by a primary key at the threshold, and
    /// must be positive and finite. The sketch is built with the default update seed.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if `threshold` or `rse` are invalid, or if the computed `lg_k`
    /// falls outside the supported range.
    pub fn with_threshold_rse(threshold: f64, rse: f64) -> Result<Self, Error> {
        Self::with_seed(compute_lg_k(threshold, rse)?, DEFAULT_UPDATE_SEED)
    }

    /// Creates a Frequent Distinct Tuples sketch with the given `lg_k` and update `seed`.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if `lg_k` is outside `4..=26` or the computed seed hash is zero.
    pub fn with_seed(lg_k: u8, seed: u64) -> Result<Self, Error> {
        let sketch = ArrayOfStringsSketchBuilder::default()
            .lg_k(lg_k)
            .seed(seed)
            .build()?;
        Ok(Self { sketch })
    }

    /// Updates the sketch with the given tuple.
    ///
    /// The tuple is used both as the hashed key (joined with `,` and hashed as UTF-16LE before the
    /// sketch's own update seed, as in [`ArrayOfStringsSketch::update_with_string_key`]) and as the
    /// retained summary. Repeated updates of the same tuple replace the retained summary in full.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` without modifying the sketch if the tuple length exceeds
    /// [`crate::aos::MAX_NUM_STRINGS`].
    pub fn update<T: AsRef<str>>(&mut self, tuple: &[T]) -> Result<(), Error> {
        self.sketch.update_with_string_key(tuple, tuple)
    }

    /// Returns the configured `lg_k`.
    pub fn lg_k(&self) -> u8 {
        self.sketch.lg_k()
    }

    /// Returns the 16-bit seed hash.
    pub fn seed_hash(&self) -> u16 {
        self.sketch.seed_hash()
    }

    /// Returns `true` if the sketch is empty.
    pub fn is_empty(&self) -> bool {
        self.sketch.is_empty()
    }

    /// Returns `true` if the sketch is in estimation mode.
    pub fn is_estimation_mode(&self) -> bool {
        self.sketch.is_estimation_mode()
    }

    /// Returns the number of retained entries.
    pub fn num_retained(&self) -> usize {
        self.sketch.num_retained()
    }

    /// Returns theta as a fraction in `[0.0, 1.0]`.
    pub fn theta(&self) -> f64 {
        self.sketch.theta()
    }

    /// Returns theta as a `u64` threshold.
    pub fn theta64(&self) -> u64 {
        self.sketch.theta64()
    }

    /// Returns the cardinality estimate of the whole retained population.
    pub fn estimate(&self) -> f64 {
        self.sketch.estimate()
    }

    /// Resets the sketch to its initial empty state while preserving configuration.
    pub fn reset(&mut self) {
        self.sketch.reset();
    }

    /// Returns a compact snapshot of this sketch in the ArrayOfStrings binary format.
    ///
    /// If `ordered` is `true`, retained entries are sorted by ascending hash. The result is a plain
    /// [`CompactArrayOfStringsSketch`] and can be deserialized back into an
    /// [`ArrayOfStringsSketch`] or any other consumer of the compact ArrayOfStrings format.
    #[must_use = "compact returns a new compact sketch without modifying this sketch"]
    pub fn compact(&self, ordered: bool) -> CompactArrayOfStringsSketch {
        self.sketch.compact(ordered)
    }

    /// Returns the grouped Frequent Distinct Tuples result using the default separator `|`.
    ///
    /// This is equivalent to [`result_with_sep`](Self::result_with_sep) with `'|'` and shares its
    /// validation contract; see that method for the out-of-bounds and empty-sketch behavior.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` under the same conditions as
    /// [`result_with_sep`](Self::result_with_sep).
    pub fn result(
        &self,
        pri_key_indices: &[usize],
        num_std_dev: NumStdDev,
        limit: i64,
    ) -> Result<Vec<Group>, Error> {
        self.result_with_sep(pri_key_indices, num_std_dev, limit, DEFAULT_SEP)
    }

    /// Returns the grouped Frequent Distinct Tuples result with an explicit primary-key separator.
    ///
    /// `pri_key_indices` selects the tuple dimensions that form each primary key; the selected
    /// strings are joined with `sep` in the given order. `num_std_dev` selects the confidence bound
    /// width. `limit` caps the number of returned groups sorted by descending count; a `limit <= 0`
    /// returns all groups.
    ///
    /// Groups are sorted by descending count; ties break by ascending primary key for a stable
    /// ordering. Each [`Group`] reports the retained count, the distinct-count estimate, the
    /// upper and lower bounds for `num_std_dev`, the fraction of all retained entries, and the
    /// estimated relative standard error.
    ///
    /// A primary-key index is rejected as out of bounds when it is at least
    /// [`MAX_NUM_STRINGS`](crate::aos::MAX_NUM_STRINGS) (no retained tuple can hold that many
    /// strings), or when it is at least the length of any retained tuple. An empty sketch has no
    /// retained tuples to group, so a request with indices below
    /// [`MAX_NUM_STRINGS`](crate::aos::MAX_NUM_STRINGS) returns an empty result, consistent with
    /// DataSketches Java's `getResult`; only indices that are structurally out of bounds are
    /// rejected for an empty sketch.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` without producing groups if any primary-key index is at least
    /// [`MAX_NUM_STRINGS`](crate::aos::MAX_NUM_STRINGS), or if any index is out of bounds for a
    /// retained tuple.
    pub fn result_with_sep(
        &self,
        pri_key_indices: &[usize],
        num_std_dev: NumStdDev,
        limit: i64,
        sep: char,
    ) -> Result<Vec<Group>, Error> {
        let processor = PostProcessor::new(self);
        processor.groups(pri_key_indices, num_std_dev, limit, sep)
    }
}

/// A grouped Frequent Distinct Tuples result.
///
/// Produced by [`FdtSketch::result`] and [`FdtSketch::result_with_sep`]. Each group aggregates the
/// retained entries sharing a primary key and reports the distinct-count estimate and confidence
/// bounds for that subset.
///
/// Because the estimate and bound fields are floating-point, [`Group`] implements [`PartialEq`] but
/// not [`Eq`].
#[derive(Debug, Clone, PartialEq)]
pub struct Group {
    count: u64,
    estimate: f64,
    upper_bound: f64,
    lower_bound: f64,
    fraction: f64,
    rse: f64,
    primary_key: String,
}

impl Group {
    /// Returns the number of retained rows associated with this group.
    pub fn count(&self) -> u64 {
        self.count
    }

    /// Returns the estimate of the original distinct population associated with this group.
    pub fn estimate(&self) -> f64 {
        self.estimate
    }

    /// Returns the upper bound of the estimate.
    pub fn upper_bound(&self) -> f64 {
        self.upper_bound
    }

    /// Returns the lower bound of the estimate.
    pub fn lower_bound(&self) -> f64 {
        self.lower_bound
    }

    /// Returns the fraction of all retained rows associated with this group.
    pub fn fraction(&self) -> f64 {
        self.fraction
    }

    /// Returns the estimated relative standard error for this group.
    pub fn rse(&self) -> f64 {
        self.rse
    }

    /// Returns the primary key string.
    pub fn primary_key(&self) -> &str {
        &self.primary_key
    }
}

/// Private post-processor that groups retained FDT entries by primary key.
///
/// Kept internal: callers reach grouped results through [`FdtSketch::result`] and
/// [`FdtSketch::result_with_sep`].
struct PostProcessor<'a> {
    sketch: &'a ArrayOfStringsSketch,
}

impl<'a> PostProcessor<'a> {
    fn new(sketch: &'a FdtSketch) -> Self {
        Self {
            sketch: &sketch.sketch,
        }
    }

    fn groups(
        &self,
        pri_key_indices: &[usize],
        num_std_dev: NumStdDev,
        limit: i64,
        sep: char,
    ) -> Result<Vec<Group>, Error> {
        // Validate primary-key indices before any empty-sketch fast path. An index at or above
        // MAX_NUM_STRINGS is structurally out of bounds: an ArrayOfStrings summary can never hold
        // that many strings, so such an index is invalid for every retained tuple and is rejected
        // regardless of whether the sketch is empty. Indices below MAX_NUM_STRINGS are validated
        // against each retained tuple's length below.
        validate_pri_key_indices(pri_key_indices)?;

        let theta64 = self.sketch.theta64();
        let total_retained = self.sketch.num_retained() as u64;

        // An empty sketch has no retained tuples to group; return an empty result, consistent
        // with DataSketches Java's `getResult`, which iterates over no entries.
        if total_retained == 0 {
            return Ok(Vec::new());
        }

        // Group retained entries by primary key, counting duplicates.
        let mut counts: HashMap<String, u64> = HashMap::new();
        for entry in self.sketch.iter() {
            let summary = entry.summary();
            let primary_key = build_primary_key(summary.values(), pri_key_indices, sep)?;
            *counts.entry(primary_key).or_default() += 1;
        }

        let mut groups: Vec<Group> = Vec::with_capacity(counts.len());
        for (primary_key, count) in counts {
            let estimate = subset_estimate(count, theta64);
            let upper_bound = subset_upper_bound(count, theta64, num_std_dev);
            let lower_bound = subset_lower_bound(count, theta64, num_std_dev);
            let fraction = if total_retained == 0 {
                0.0
            } else {
                count as f64 / total_retained as f64
            };
            let rse = if estimate == 0.0 {
                0.0
            } else {
                (subset_upper_bound(count, theta64, NumStdDev::One) / estimate) - 1.0
            };
            groups.push(Group {
                count,
                estimate,
                upper_bound,
                lower_bound,
                fraction,
                rse,
                primary_key,
            });
        }

        // Sort by descending count, then ascending primary key for a stable order on ties.
        groups.sort_by(|a, b| {
            b.count
                .cmp(&a.count)
                .then_with(|| a.primary_key.cmp(&b.primary_key))
        });

        if limit > 0 {
            let limit = usize::try_from(limit).unwrap_or(groups.len());
            groups.truncate(limit);
        }
        Ok(groups)
    }
}

fn build_primary_key(
    tuple: &[String],
    pri_key_indices: &[usize],
    sep: char,
) -> Result<String, Error> {
    if pri_key_indices.is_empty() {
        return Ok(String::new());
    }
    if let Some(&bad) = pri_key_indices.iter().find(|&&idx| idx >= tuple.len()) {
        return Err(Error::invalid_argument(format!(
            "primary-key index {bad} is out of bounds for a tuple of length {}",
            tuple.len()
        )));
    }
    let mut key = String::new();
    for (i, &idx) in pri_key_indices.iter().enumerate() {
        if i > 0 {
            key.push(sep);
        }
        key.push_str(&tuple[idx]);
    }
    Ok(key)
}

/// Rejects primary-key indices that are structurally out of bounds, independent of any retained
/// tuple. An `ArrayOfStrings` summary can hold at most [`MAX_NUM_STRINGS`] strings, so an index at
/// or above that bound can never be valid and is rejected before the empty-sketch fast path.
fn validate_pri_key_indices(pri_key_indices: &[usize]) -> Result<(), Error> {
    if let Some(&bad) = pri_key_indices.iter().find(|&&idx| idx >= MAX_NUM_STRINGS) {
        return Err(Error::invalid_argument(format!(
            "primary-key index {bad} is at or above the maximum tuple length of {MAX_NUM_STRINGS}"
        )));
    }
    Ok(())
}

/// Subset estimate matching Java's `TupleSketch.getEstimate(int)`.
fn subset_estimate(subset_retained: u64, theta64: u64) -> f64 {
    if theta64 == MAX_THETA {
        return subset_retained as f64;
    }
    common::estimate(subset_retained as usize, theta64)
}

/// Subset lower bound matching Java's `TupleSketch.getLowerBound(int, int)`.
fn subset_lower_bound(subset_retained: u64, theta64: u64, num_std_dev: NumStdDev) -> f64 {
    if theta64 == MAX_THETA {
        return subset_retained as f64;
    }
    common::lower_bound(subset_retained as usize, theta64, num_std_dev)
}

/// Subset upper bound matching Java's `TupleSketch.getUpperBound(int, int)`.
fn subset_upper_bound(subset_retained: u64, theta64: u64, num_std_dev: NumStdDev) -> f64 {
    if theta64 == MAX_THETA {
        return subset_retained as f64;
    }
    common::upper_bound(subset_retained as usize, theta64, num_std_dev)
}
