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

use super::SketchSlice;
use crate::error::Error;

/// A deserializer for a value of type `T`.
///
/// Stateless or single-shot deserializers implement this trait by value.
/// Stateful deserializers such as [`SketchSlice`] implement it for `&mut Self`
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

impl<'a> SeededDeserializer<&'a [u8]> {
    /// Creates a deserializer for a whole byte slice and rejects trailing bytes during decoding.
    pub fn new(bytes: &'a [u8], seed: u64) -> Self {
        Self { input: bytes, seed }
    }
}

impl<'a, 'b> SeededDeserializer<&'a mut SketchSlice<'b>> {
    /// Creates a deserializer that advances the cursor by one frame only on success.
    pub fn from_slice(slice: &'a mut SketchSlice<'b>, seed: u64) -> Self {
        Self { input: slice, seed }
    }
}

impl<I> SeededDeserializer<I> {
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
