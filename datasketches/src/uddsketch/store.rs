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

use std::sync::OnceLock;

use crate::uddsketch::mapping::collapse_key;

const EMPTY_SLOT: u32 = u32::MAX;
const INDEX_THRESHOLD: usize = 16;
const MIN_SLOTS_CAP: usize = 64;
const FIBONACCI_MULTIPLIER: u64 = 0x9e37_79b9_7f4a_7c15;

#[derive(Clone, Copy, Debug)]
pub struct Bucket {
    pub key: i64,
    pub count: u64,
}

/// Counter buckets for one sign (positive magnitudes) with append-only out-of-order accumulation,
/// a lazy open-addressed `u32` hash index once retained buckets reach `INDEX_THRESHOLD`, and
/// cached/deferred sorting for queries, merges, collapses, and serialization.
#[derive(Debug)]
pub struct BucketStore {
    entries: Vec<Bucket>,
    total_weight: u64,
    slots: Vec<u32>,
    previous_len: u32,
    sorted: bool,
    sorted_cache: OnceLock<Box<[Bucket]>>,
}

impl Default for BucketStore {
    fn default() -> Self {
        Self::from_sorted_unchecked(Vec::new(), 0)
    }
}

impl Clone for BucketStore {
    fn clone(&self) -> Self {
        if let Some(cached) = self.sorted_cache.get() {
            Self::from_sorted_unchecked(cached.to_vec(), self.total_weight)
        } else {
            Self {
                entries: self.entries.clone(),
                total_weight: self.total_weight,
                slots: self.slots.clone(),
                previous_len: self.previous_len,
                sorted: self.sorted,
                sorted_cache: OnceLock::new(),
            }
        }
    }
}

impl BucketStore {
    pub fn from_sorted_unchecked(entries: Vec<Bucket>, total_weight: u64) -> Self {
        Self {
            entries,
            total_weight,
            slots: Vec::new(),
            previous_len: 0,
            sorted: true,
            sorted_cache: OnceLock::new(),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[inline]
    pub fn total_weight(&self) -> u64 {
        self.total_weight
    }

    pub fn estimated_size(&self) -> usize {
        let cache_bytes = self
            .sorted_cache
            .get()
            .map_or(0, |cached| cached.len() * size_of::<Bucket>());
        self.entries.capacity() * size_of::<Bucket>()
            + self.slots.capacity() * size_of::<u32>()
            + cache_bytes
    }

    pub fn reset(&mut self) {
        self.previous_len = self.entries.len() as u32;
        self.entries.clear();
        self.total_weight = 0;
        // Retain allocated capacity without zeroing unused slots for subsequent small streams.
        self.slots.clear();
        self.sorted = true;
        self.sorted_cache.take();
    }

    pub fn clone_from_store(&mut self, other: &Self) {
        self.entries.clear();
        self.entries.extend_from_slice(other.sorted_buckets());
        self.total_weight = other.total_weight;
        self.slots.clear();
        self.sorted = true;
        self.sorted_cache.take();
    }

    #[inline]
    pub fn insert(&mut self, key: i64, weight: u64) {
        debug_assert!(weight > 0);
        self.sorted_cache.take();
        self.total_weight += weight;

        let new_bucket = Bucket { key, count: weight };
        let Some(last) = self.entries.last_mut() else {
            self.entries.push(new_bucket);
            return;
        };
        if last.key == key {
            last.count += weight;
            return;
        }

        if self.slots.is_empty() {
            if self.sorted && last.key < key {
                self.entries.push(new_bucket);
                return;
            }
            if self.entries.len() < INDEX_THRESHOLD {
                for bucket in &mut self.entries {
                    if bucket.key == key {
                        bucket.count += weight;
                        return;
                    }
                }
                self.entries.push(new_bucket);
                self.sorted = false;
                return;
            }
            self.rebuild_slots();
        }

        let index = self.index_bucket(key, self.entries.len());
        if index < self.entries.len() {
            self.entries[index].count += weight;
            return;
        }

        self.sorted = false;
        self.entries.push(new_bucket);
        if self.entries.len() * 2 > self.slots.len() {
            self.rebuild_slots();
        }
    }

    /// Returns buckets in ascending key order, caching the sorted view until the next mutation.
    #[inline]
    pub fn sorted_buckets(&self) -> &[Bucket] {
        if self.sorted || self.entries.len() <= 1 {
            &self.entries
        } else {
            self.sorted_cache.get_or_init(|| {
                let mut sorted = self.entries.clone().into_boxed_slice();
                sort_buckets(&mut sorted);
                sorted
            })
        }
    }

    /// Collapses all bucket keys by `shift` levels in-place (`ceil(key / 2^shift)`).
    pub fn collapse(&mut self, shift: u8) {
        if self.entries.is_empty() {
            return;
        }

        // Sorted buckets with the same collapsed key are adjacent. For indexed
        // buckets, rebuild the index as we compact instead of sorting on every collapse.
        if self.slots.is_empty() {
            self.ensure_sorted();
        } else {
            self.sorted_cache.take();
            self.slots.fill(EMPTY_SLOT);
        }

        let mut write = 0;
        for read in 0..self.entries.len() {
            let mut bucket = self.entries[read];
            bucket.key = collapse_key(bucket.key, shift);
            let index = if !self.slots.is_empty() {
                self.index_bucket(bucket.key, write)
            } else if write > 0 && self.entries[write - 1].key == bucket.key {
                write - 1
            } else {
                write
            };
            if index == write {
                self.entries[write] = bucket;
                write += 1;
            } else {
                self.entries[index].count += bucket.count;
            }
        }
        self.entries.truncate(write);
    }

    /// Merges `other`'s buckets (collapsed on the fly by `other_shift` levels) into `self` (first
    /// collapsed by `self_shift` levels). Caller validates combined weight overflow beforehand.
    pub fn merge_collapsed<const ALLOW_INDEX: bool>(
        &mut self,
        self_shift: u8,
        other: &Self,
        other_shift: u8,
    ) {
        if self_shift > 0 {
            self.collapse(self_shift);
        }
        if other.is_empty() {
            return;
        }
        // Building the index pays off for smaller partials. Once built, keep
        // using it for similar-sized inputs to avoid sorting between merges.
        let ratio = if self.slots.is_empty() { 2 } else { 1 };
        if ALLOW_INDEX && self.len() >= ratio * other.len() {
            for bucket in &other.entries {
                self.insert(collapse_key(bucket.key, other_shift), bucket.count);
            }
            return;
        }
        self.ensure_sorted();
        if self.is_empty() && other_shift == 0 {
            self.clone_from_store(other);
            return;
        }

        let right = other.sorted_buckets();
        let m = self.entries.len();
        let n = right.len();
        let total_cap = m + n;
        self.entries.resize(total_cap, Bucket { key: 0, count: 0 });

        let mut i = m;
        let mut j = n;
        let mut write = total_cap;

        // `write >= i + j` holds throughout: each step decrements `write` by 1 and `i + j` by
        // at least 1, so `write - 1 >= i` whenever `j > 0` and unread `self.entries[..i]` is
        // intact.
        while j > 0 {
            j -= 1;
            let b_key = collapse_key(right[j].key, other_shift);
            let mut b_count = right[j].count;
            while other_shift > 0 && j > 0 && collapse_key(right[j - 1].key, other_shift) == b_key {
                j -= 1;
                b_count += right[j].count;
            }

            if i > 0 && self.entries[i - 1].key > b_key {
                // A small incoming sketch can leave long runs of the accumulator intact.
                // The first key of a sorted block tells us whether the whole block moves.
                const BLOCK: usize = 8;
                while i >= BLOCK && self.entries[i - BLOCK].key > b_key {
                    i -= BLOCK;
                    write -= BLOCK;
                    self.entries.copy_within(i..i + BLOCK, write);
                }
                while i > 0 && self.entries[i - 1].key > b_key {
                    i -= 1;
                    write -= 1;
                    self.entries[write] = self.entries[i];
                }
            }

            if i > 0 && self.entries[i - 1].key == b_key {
                i -= 1;
                b_count += self.entries[i].count;
            }
            write -= 1;
            self.entries[write] = Bucket {
                key: b_key,
                count: b_count,
            };
        }

        if write > i {
            let new_len = i + (total_cap - write);
            self.entries.copy_within(write..total_cap, i);
            self.entries.truncate(new_len);
        }

        self.total_weight += other.total_weight;
        // Defer index rebuild until budget enforcement finishes collapsing if needed.
        self.slots.clear();
        self.sorted = true;
    }

    #[inline]
    fn ensure_sorted(&mut self) {
        if let Some(cached) = self.sorted_cache.take() {
            self.entries.copy_from_slice(&cached);
            self.slots.clear();
            self.sorted = true;
        } else if !self.sorted {
            sort_buckets(&mut self.entries);
            self.slots.clear();
            self.sorted = true;
        }
    }

    fn rebuild_slots(&mut self) {
        // Leave headroom for groups similar to the previous one without clearing
        // the largest group's table for every small group after a reset.
        let minimum = (self.entries.len() * 2).max(MIN_SLOTS_CAP);
        let reuse_limit = (self.previous_len as usize * 4).max(minimum * 8);
        let needed = self
            .slots
            .capacity()
            .clamp(minimum, reuse_limit)
            .next_power_of_two();
        self.slots.clear();
        self.slots.resize(needed, EMPTY_SLOT);
        for index in 0..self.entries.len() {
            self.index_bucket(self.entries[index].key, index);
        }
    }

    /// Returns the existing bucket index for `key`, or reserves `next` for a new bucket.
    #[inline]
    fn index_bucket(&mut self, key: i64, next: usize) -> usize {
        let mask = self.slots.len() - 1;
        // Fibonacci hashing spreads consecutive bucket keys across the power-of-two table.
        let mixed = (key as u64).wrapping_mul(FIBONACCI_MULTIPLIER);
        let mut probe = (mixed >> (mask as u64).leading_zeros()) as usize;
        loop {
            let slot = &mut self.slots[probe];
            if *slot == EMPTY_SLOT {
                *slot = next as u32;
                return next;
            }
            let index = *slot as usize;
            if self.entries[index].key == key {
                return index;
            }
            probe = (probe + 1) & mask;
        }
    }
}

// Two base-512 digits cover 262,144 consecutive keys, including ranges crossing zero.
const RADIX: usize = 512;

fn sort_buckets(entries: &mut [Bucket]) {
    // Small inputs cost less to compare than to initialize both histograms.
    if entries.len() >= 128 {
        if entries.is_sorted_by(|a, b| a.key > b.key) {
            entries.reverse();
            return;
        }
        let (min, max) = entries.iter().fold((i64::MAX, i64::MIN), |(lo, hi), b| {
            (lo.min(b.key), hi.max(b.key))
        });
        if max.abs_diff(min) < (RADIX * RADIX) as u64 {
            radix_sort(entries, min);
            return;
        }
    }
    entries.sort_unstable_by_key(|b| b.key);
}

fn radix_sort(entries: &mut [Bucket], min: i64) {
    let offset = |bucket: &Bucket| (bucket.key - min) as usize;
    let mut low = [0usize; RADIX];
    let mut high = [0usize; RADIX];
    for bucket in entries.iter() {
        let key = offset(bucket);
        low[key % RADIX] += 1;
        high[key / RADIX] += 1;
    }
    for i in 1..RADIX {
        low[i] += low[i - 1];
        high[i] += high[i - 1];
    }

    let mut scratch = vec![Bucket { key: 0, count: 0 }; entries.len()];
    for bucket in entries.iter() {
        let end = &mut low[offset(bucket) % RADIX];
        *end -= 1;
        scratch[*end] = *bucket;
    }
    // Walk backwards so filling from the end preserves low-digit order within each bin.
    for &bucket in scratch.iter().rev() {
        let end = &mut high[offset(&bucket) / RADIX];
        *end -= 1;
        entries[*end] = bucket;
    }
}

/// Number of buckets whose counts a seek sums before testing the target, so long walks branch
/// once per block instead of once per bucket.
const SEEK_BLOCK: usize = 16;

/// Returns the key of the bucket holding zero-based `target` within `total_weight`.
#[inline]
pub fn key_at_rank_in_slice(mut entries: &[Bucket], total_weight: u64, target: u64) -> i64 {
    debug_assert!(target < total_weight);
    // Each bucket has positive weight, so equal totals imply unit counts.
    if total_weight == entries.len() as u64 {
        return entries[target as usize].key;
    }
    // Walk from the nearer end so high-percentile queries (`p90`, `p99`) touch only the tail.
    if target <= total_weight / 2 {
        let mut acc = 0;
        seek_front(&mut entries, &mut acc, target)
    } else {
        let mut rem = total_weight;
        seek_back(&mut entries, &mut rem, target)
    }
}

/// Advances a front-to-back walk to the bucket holding `target`, returning its key.
///
/// `entries` holds the unvisited buckets and `*acc` the weight of the buckets before them;
/// `target` must be at least `*acc` and below the total weight. On return, `entries` starts just
/// past the returned bucket and `*acc` includes it.
#[inline(always)]
pub fn seek_front(entries: &mut &[Bucket], acc: &mut u64, target: u64) -> i64 {
    // Sum whole blocks without a branch per bucket, then scan the target block.
    while let Some((block, rest)) = entries.split_first_chunk::<SEEK_BLOCK>() {
        let weight: u64 = block.iter().map(|bucket| bucket.count).sum();
        if target < *acc + weight {
            break;
        }
        *acc += weight;
        *entries = rest;
    }
    while let Some((bucket, rest)) = entries.split_first() {
        *entries = rest;
        *acc += bucket.count;
        if target < *acc {
            return bucket.key;
        }
    }
    unreachable!("target is below the total weight")
}

/// Mirror of [`seek_front`] walking back to front.
///
/// `entries` holds the unvisited buckets and `*rem` their total weight; `target` must be below
/// `*rem`. On return, `entries` ends just before the returned bucket and `*rem` excludes it.
#[inline(always)]
pub fn seek_back(entries: &mut &[Bucket], rem: &mut u64, target: u64) -> i64 {
    while let Some((rest, block)) = entries.split_last_chunk::<SEEK_BLOCK>() {
        let weight: u64 = block.iter().map(|bucket| bucket.count).sum();
        if target >= *rem - weight {
            break;
        }
        *rem -= weight;
        *entries = rest;
    }
    while let Some((bucket, rest)) = entries.split_last() {
        *entries = rest;
        *rem -= bucket.count;
        if target >= *rem {
            return bucket.key;
        }
    }
    unreachable!("target is below the total weight")
}
