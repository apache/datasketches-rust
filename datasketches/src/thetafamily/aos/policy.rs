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

//! Summary type, combination policy, and multi-string key hashing for ArrayOfStrings sketches.

use std::fmt;
use std::hash::Hasher;

use crate::codec::BytesReader;
use crate::codec::BytesWriter;
use crate::codec::Value;
use crate::error::Error;
use crate::hash::XxHash64;
use crate::tuple::SummaryCombinePolicy;
use crate::tuple::SummaryPolicy;
use crate::tuple::SummaryUpdatePolicy;

/// The fixed UTF-16 seed used by DataSketches Java's `Util.stringArrHash` for multi-string keys.
///
/// Cross-language key hashing for ArrayOfStrings shares this seed regardless of the sketch's own
/// update seed, matching DataSketches Java, C++, and Go.
pub(crate) const STRING_ARR_HASH_SEED: u64 = 0x7A3CCA71;

/// Maximum number of strings (`num_nodes`) retained by a single summary.
///
/// DataSketches Java, C++, and Go all require the summary array length to fit in a signed byte,
/// so values above `127` cannot be exchanged and are rejected at update time.
pub const MAX_NUM_STRINGS: usize = 127;

/// A retained summary holding a variable-size array of UTF-8 strings.
///
/// Each entry of an ArrayOfStrings sketch pairs a 63-bit key hash with one `ArrayOfStringsSummary`.
/// Repeated updates with the same key replace the retained summary in full, so the last update
/// wins. Union and intersection keep the left-hand (first-seen) summary unchanged.
#[derive(Clone, Default)]
pub struct ArrayOfStringsSummary {
    values: Box<[String]>,
}

impl fmt::Debug for ArrayOfStringsSummary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.values.iter()).finish()
    }
}

impl ArrayOfStringsSummary {
    /// Creates a summary from the given strings.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` without allocating a summary if `values.len()` exceeds
    /// [`MAX_NUM_STRINGS`](crate::aos::MAX_NUM_STRINGS).
    pub fn new(values: impl Into<Box<[String]>>) -> Result<Self, Error> {
        let values = values.into();
        check_num_strings(values.len())?;
        Ok(Self { values })
    }

    /// Returns the retained strings.
    pub fn values(&self) -> &[String] {
        &self.values
    }

    /// Returns the number of retained strings.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Returns `true` if the summary holds no strings.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Returns an estimate of the heap memory used by this summary's string storage, in bytes.
    ///
    /// This counts the boxed slice backing array (`num_strings * size_of::<String>()`) plus the
    /// byte capacity of each retained string. It excludes the fixed inline size of the
    /// [`ArrayOfStringsSummary`] itself, which callers account for via the enclosing sketch's
    /// per-entry overhead.
    pub fn heap_size(&self) -> usize {
        self.values.len() * std::mem::size_of::<String>()
            + self.values.iter().map(|s| s.capacity()).sum::<usize>()
    }
}

impl From<Vec<String>> for ArrayOfStringsSummary {
    /// Creates a summary from `values`.
    ///
    /// # Panics
    ///
    /// Panics if `values.len()` exceeds
    /// [`MAX_NUM_STRINGS`](crate::aos::MAX_NUM_STRINGS). Use [`ArrayOfStringsSummary::new`] for a
    /// fallible constructor.
    fn from(values: Vec<String>) -> Self {
        check_num_strings(values.len()).expect("summary length within MAX_NUM_STRINGS");
        Self {
            values: values.into_boxed_slice(),
        }
    }
}

impl Value for ArrayOfStringsSummary {
    fn encode(&self, writer: &mut BytesWriter) {
        let num_nodes = u8::try_from(self.values.len()).expect("num_nodes fits u8");
        let mut total_bytes: u32 = 5;
        for s in self.values.iter() {
            total_bytes = total_bytes
                .checked_add(4)
                .and_then(|t| t.checked_add(u32::try_from(s.len()).ok()?))
                .expect("summary total_bytes fits u32");
        }
        writer.write_u32_le(total_bytes);
        writer.write_u8(num_nodes);
        for s in self.values.iter() {
            let len = u32::try_from(s.len()).expect("string length fits u32");
            writer.write_u32_le(len);
            writer.write_slice(s.as_bytes());
        }
    }

    fn decode(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        let total_bytes = reader.read_u32_le()? as usize;
        let num_nodes = usize::from(reader.read_u8()?);
        if num_nodes > MAX_NUM_STRINGS {
            return Err(Error::deserial(format!(
                "ArrayOfStrings summary has {num_nodes} nodes, more than the {MAX_NUM_STRINGS} limit"
            )));
        }
        // total_bytes includes its own 4-byte field plus the 1-byte node count and one 4-byte
        // length per string.
        let min_total = 5 + num_nodes * 4;
        if total_bytes < min_total {
            return Err(Error::deserial(format!(
                "ArrayOfStrings summary total_bytes {total_bytes} is smaller than its node count {num_nodes}"
            )));
        }
        let remaining_payload = total_bytes
            .checked_sub(min_total)
            .ok_or_else(|| Error::deserial("ArrayOfStrings summary total_bytes underflow"))?;

        let mut values = Vec::with_capacity(num_nodes);
        let mut payload_left = remaining_payload;
        for _ in 0..num_nodes {
            let len = reader.read_u32_le()? as usize;
            payload_left = payload_left.checked_sub(len).ok_or_else(|| {
                Error::deserial("ArrayOfStrings summary total_bytes is too small")
            })?;
            let bytes = reader.read_slice(len)?;
            let text = std::str::from_utf8(bytes)
                .map_err(|error| Error::deserial(format!("invalid UTF-8 string: {error}")))?
                .to_owned();
            values.push(text);
        }
        if payload_left != 0 {
            return Err(Error::deserial(
                "ArrayOfStrings summary total_bytes does not match its contents",
            ));
        }
        Ok(Self {
            values: values.into_boxed_slice(),
        })
    }
}

/// Validates that a summary length fits the cross-language `0..=127` node limit.
pub(crate) fn check_num_strings(len: usize) -> Result<(), Error> {
    if len > MAX_NUM_STRINGS {
        return Err(Error::invalid_argument(format!(
            "ArrayOfStrings summary length {len} exceeds the maximum of {MAX_NUM_STRINGS}"
        )));
    }
    Ok(())
}

/// Hashes a multi-string key the way DataSketches Java's `Util.stringArrHash` does.
///
/// The strings are joined with `,` (no escaping) and the joined string is hashed with XXH64 seeded
/// with the fixed cross-language seed `0x7A3CCA71`, feeding the characters as UTF-16LE code units.
/// The returned 64-bit hash is then hashed again with the sketch's own update seed when used as a
/// key.
///
/// Keys that join to the same concatenated string, such as `["a,b"]` and `["a", "b"]`, or `[]` and
/// `[""]`, hash identically. Escape or encode commas in key elements before updating when that
/// ambiguity matters.
pub fn string_arr_hash<S, I>(keys: I) -> u64
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut hasher = XxHash64::with_seed(STRING_ARR_HASH_SEED);
    let mut first = true;
    for key in keys {
        if !first {
            // Comma as a UTF-16LE code unit, matching Java's char-array hash input.
            hasher.write(&[0x2C, 0x00]);
        }
        first = false;
        // Rust strings are valid UTF-8, so encode each char as one or two UTF-16LE code units.
        let mut buf = [0u8; 2];
        for unit in key.as_ref().encode_utf16() {
            buf.copy_from_slice(&unit.to_le_bytes());
            hasher.write(&buf);
        }
    }
    hasher.finish()
}

/// Summary policy for ArrayOfStrings sketches.
///
/// Repeated updates of the same key replace the retained summary in full. Union and intersection
/// keep the left-hand (first-seen) summary unchanged, so [`SummaryCombinePolicy::combine`] is a
/// no-op.
#[derive(Debug, Clone, Copy, Default)]
pub struct ArrayOfStringsPolicy;

impl SummaryPolicy for ArrayOfStringsPolicy {
    type Summary = ArrayOfStringsSummary;

    fn create(&self) -> Self::Summary {
        ArrayOfStringsSummary::default()
    }
}

impl SummaryUpdatePolicy<Vec<String>> for ArrayOfStringsPolicy {
    fn validate_update(&self, value: &Vec<String>) {
        // Validate before the sketch hashes, screens, or flips is_empty so a rejected update
        // leaves every observable field unchanged (atomic across catch_unwind).
        check_num_strings(value.len()).expect("summary length within MAX_NUM_STRINGS");
    }

    /// Replaces the retained summary with `value`.
    ///
    /// # Panics
    ///
    /// Panics if `value.len()` exceeds
    /// [`MAX_NUM_STRINGS`](crate::aos::MAX_NUM_STRINGS). The check runs in
    /// [`SummaryUpdatePolicy::validate_update`] before this method is reached, and
    /// [`ArrayOfStringsSummary::from`] re-checks it before `summary` is modified, so an overflow
    /// leaves the retained summary unchanged. The
    /// [`ArrayOfStringsSketch`](crate::aos::ArrayOfStringsSketch) wrapper validates the length
    /// and returns `InvalidArgument` instead of reaching this path.
    fn update(&self, summary: &mut Self::Summary, value: Vec<String>) {
        *summary = ArrayOfStringsSummary::from(value);
    }
}

impl SummaryCombinePolicy for ArrayOfStringsPolicy {
    fn combine(&self, _summary: &mut Self::Summary, _other: &Self::Summary) {
        // Keep the left-hand summary unchanged.
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::XxHash64;

    fn utf16le_bytes(s: &str) -> Vec<u8> {
        let mut out = Vec::new();
        for unit in s.encode_utf16() {
            out.extend_from_slice(&unit.to_le_bytes());
        }
        out
    }

    fn xxhash_of_utf16le_concat(keys: &[&str]) -> u64 {
        let mut joined = Vec::new();
        for (i, k) in keys.iter().enumerate() {
            if i > 0 {
                joined.extend_from_slice(&[0x2C, 0x00]);
            }
            joined.extend_from_slice(&utf16le_bytes(k));
        }
        let mut h = XxHash64::with_seed(STRING_ARR_HASH_SEED);
        h.write(&joined);
        h.finish()
    }

    #[test]
    fn string_arr_hash_matches_manual_utf16le() {
        let cases: Vec<Vec<&str>> = vec![
            vec![],
            vec![""],
            vec!["a", "b"],
            vec!["\u{0D0C}"],
            vec!["\u{1F511}"],
            vec!["a", "\u{1F511}", ""],
        ];
        for keys in &cases {
            assert_eq!(
                string_arr_hash(keys.iter()),
                xxhash_of_utf16le_concat(keys),
                "{keys:?}"
            );
        }
    }
}
