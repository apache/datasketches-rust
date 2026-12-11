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

use crate::codec::SketchSlice;
use crate::error::Error;

/// A deserializer for a complete sketch image in a byte slice.
pub trait Deserializer<T> {
    /// Deserializes a single complete value from `bytes`, rejecting trailing bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if `bytes` is
    /// truncated, malformed, violates the target sketch's invariants, or contains trailing bytes
    /// beyond the serialized image.
    fn deserialize(self, bytes: &[u8]) -> Result<T, Error>;
}

/// A deserializer for a single self-delimiting sketch frame at the front of a byte slice.
pub trait FrameDeserializer<T>: Deserializer<T> {
    /// Deserializes one self-delimiting frame from the front of `bytes`, returning the
    /// decoded value and the remaining unread bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the leading
    /// frame in `bytes` is truncated, malformed, or violates the target sketch's invariants.
    fn deserialize_frame(self, bytes: &[u8]) -> Result<(T, &[u8]), Error>;
}

/// A deserializer configured with a custom hash seed for seeded sketch families.
///
/// It implements [`Deserializer`] and [`FrameDeserializer`] for seeded sketch families. Decoding
/// returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the seed's 16-bit
/// hash is `0` or differs from a seed hash validated by the image format.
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

#[allow(dead_code)] // unused when no self-delimiting sketch feature is enabled
pub fn decode_frame<T>(
    bytes: &[u8],
    f: impl FnOnce(&mut SketchSlice<'_>) -> Result<T, Error>,
) -> Result<(T, &[u8]), Error> {
    let mut cursor = SketchSlice::new(bytes);
    let value = f(&mut cursor)?;
    Ok((value, cursor.remaining()))
}
