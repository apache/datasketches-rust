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

use crate::error::Error;

/// A deserializer that decodes a complete sketch image from a byte slice.
pub trait Deserializer<T> {
    /// Deserializes a single complete value from `bytes`, rejecting trailing bytes.
    ///
    /// # Errors
    ///
    /// Returns an error if `bytes` is truncated, malformed, violates the target sketch's
    /// invariants, or contains trailing bytes beyond the serialized image.
    fn deserialize(self, bytes: &[u8]) -> Result<T, Error>;
}

/// A deserializer that decodes one self-delimiting sketch frame from the front of a byte slice.
pub trait FrameDeserializer<T>: Deserializer<T> {
    /// Deserializes one self-delimiting frame from the front of `bytes`, returning the
    /// decoded value and the remaining unread bytes.
    ///
    /// # Errors
    ///
    /// Returns an error if the leading frame in `bytes` is truncated, malformed, or violates
    /// the target sketch's invariants.
    fn deserialize_frame(self, bytes: &[u8]) -> Result<(T, &[u8]), Error>;
}

/// A deserializer configured with a custom hash seed for seeded sketch families.
///
/// Decoding returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the
/// seed's 16-bit hash is the reserved value `0` or differs from the serialized seed hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SeededDeserializer {
    seed: u64,
}

impl SeededDeserializer {
    /// Creates a deserializer configured with `seed`.
    pub fn new(seed: u64) -> Self {
        Self { seed }
    }

    /// Returns the configured hash seed.
    pub fn seed(&self) -> u64 {
        self.seed
    }
}

#[cfg(any(
    feature = "aod",
    feature = "bloom",
    feature = "countmin",
    feature = "cpc",
    feature = "ddsketch",
    feature = "frequencies",
    feature = "hll",
    feature = "kll",
    feature = "quantiles",
    feature = "req",
    feature = "tdigest",
    feature = "theta",
    feature = "tuple",
    feature = "uddsketch",
    feature = "xor",
))]
pub(crate) fn decode_frame<T>(
    bytes: &[u8],
    f: impl FnOnce(&mut super::SketchSlice<'_>) -> Result<T, Error>,
) -> Result<(T, &[u8]), Error> {
    let mut cursor = super::SketchSlice::new(bytes);
    let value = f(&mut cursor)?;
    Ok((value, cursor.remaining()))
}
