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

/// A deserializer for a value of type `T`.
///
/// Stateless or single-shot deserializers implement this trait by value.
/// Stateful deserializers such as [`SketchSlice`](super::SketchSlice) implement it for `&mut Self`
/// so callers retain ownership of the cursor state across calls.
/// When reusing a `cursor: &mut SketchSlice<'_>` across calls, pass `&mut *cursor`
/// to reborrow it explicitly instead of moving the mutable reference.
pub trait Deserializer<T> {
    /// Deserializes one value.
    ///
    /// # Errors
    ///
    /// Returns an error if the input cannot be decoded.
    fn deserialize(self) -> Result<T, Error>;
}

/// A deserializer input paired with a custom hash seed.
///
/// Decoding returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData)
/// if the seed's 16-bit hash is the reserved value `0` or differs from the serialized seed hash.
#[derive(Debug, Clone, Copy)]
pub struct SeededDeserializer<I> {
    #[allow(dead_code)] // Only seeded sketch decoders consume the input.
    input: I,
    seed: u64,
}

impl<I> SeededDeserializer<I> {
    /// Creates a deserializer using `seed` to decode `input`.
    ///
    /// Pass a byte slice (or any `AsRef<[u8]>`) for strict whole-slice decoding that rejects
    /// trailing bytes, or `&mut SketchSlice<'_>` for transactional single-frame decoding.
    pub fn new(seed: u64, input: I) -> Self {
        Self { input, seed }
    }

    /// Returns the hash seed used for decoding.
    pub fn seed(&self) -> u64 {
        self.seed
    }

    #[cfg(any(
        feature = "aod",
        feature = "countmin",
        feature = "cpc",
        feature = "theta",
        feature = "tuple",
    ))]
    pub(crate) fn into_parts(self) -> (I, u64) {
        (self.input, self.seed)
    }
}
