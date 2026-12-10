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
/// Concrete deserializers such as [`FrameDeserializer`], [`SeededDeserializer`], and
/// family-specific deserializers implement this trait by value. Bare `&[u8]` and
/// `&mut SketchSlice<'_>` inputs do not implement it. Use the sketch's `deserialize` method for
/// default whole-slice decoding or [`FrameDeserializer`] for transactional single-frame decoding.
pub trait Deserializer<T> {
    /// Deserializes one value.
    ///
    /// # Errors
    ///
    /// Returns an error if the input cannot be decoded.
    fn deserialize(self) -> Result<T, Error>;
}

#[derive(Debug)]
#[allow(dead_code)] // Only seeded and t-digest decoders consume the input.
pub(crate) enum DecodeInput<'a, 'b> {
    Bytes(&'a [u8]),
    Frame(&'a mut SketchSlice<'b>),
}

#[cfg(any(
    feature = "aod",
    feature = "countmin",
    feature = "cpc",
    feature = "tdigest",
    feature = "theta",
    feature = "tuple",
))]
impl DecodeInput<'_, '_> {
    #[cfg(any(
        feature = "aod",
        feature = "cpc",
        feature = "tdigest",
        feature = "theta",
        feature = "tuple"
    ))]
    pub(crate) fn decode<T>(
        self,
        name: &'static str,
        f: impl FnOnce(&mut SketchSlice<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.decode_with_eof(name, |cursor, _| f(cursor))
    }

    pub(crate) fn decode_with_eof<T>(
        self,
        name: &'static str,
        f: impl FnOnce(&mut SketchSlice<'_>, bool) -> Result<T, Error>,
    ) -> Result<T, Error> {
        match self {
            Self::Bytes(bytes) => {
                let mut cursor = SketchSlice::new(bytes);
                let value = f(&mut cursor, true)?;
                super::assert::ensure_consumed(&cursor, name)?;
                Ok(value)
            }
            Self::Frame(slice) => {
                let mut cursor = *slice;
                let value = f(&mut cursor, false)?;
                *slice = cursor;
                Ok(value)
            }
        }
    }
}

/// A deserializer that decodes one self-delimiting sketch frame from a [`SketchSlice`].
///
/// Advances the underlying cursor on success and leaves it unchanged on error.
#[derive(Debug)]
pub struct FrameDeserializer<'a, 'b> {
    #[allow(dead_code)] // Only frame decoders consume the cursor.
    slice: &'a mut SketchSlice<'b>,
}

impl<'a, 'b> FrameDeserializer<'a, 'b> {
    /// Creates a frame deserializer backed by `slice`.
    pub fn new(slice: &'a mut SketchSlice<'b>) -> Self {
        Self { slice }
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
    #[allow(dead_code)]
    pub(crate) fn decode<T>(
        self,
        f: impl FnOnce(&mut SketchSlice<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut cursor = *self.slice;
        let value = f(&mut cursor)?;
        *self.slice = cursor;
        Ok(value)
    }
}

/// A deserializer input paired with a custom hash seed.
///
/// Decoding returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData)
/// if the seed's 16-bit hash is the reserved value `0` or differs from the serialized seed hash.
#[derive(Debug)]
pub struct SeededDeserializer<'a, 'b> {
    #[allow(dead_code)] // Only seeded sketch decoders consume the input.
    input: DecodeInput<'a, 'b>,
    seed: u64,
}

impl<'a> SeededDeserializer<'a, 'a> {
    /// Creates a deserializer that decodes all of `bytes` with `seed` and rejects trailing bytes.
    pub fn new(seed: u64, bytes: &'a [u8]) -> Self {
        Self {
            input: DecodeInput::Bytes(bytes),
            seed,
        }
    }
}

impl<'a, 'b> SeededDeserializer<'a, 'b> {
    /// Creates a deserializer that decodes one frame with `seed`, advancing `slice` only on
    /// success.
    pub fn frame(seed: u64, slice: &'a mut SketchSlice<'b>) -> Self {
        Self {
            input: DecodeInput::Frame(slice),
            seed,
        }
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
    pub(crate) fn into_parts(self) -> (DecodeInput<'a, 'b>, u64) {
        (self.input, self.seed)
    }
}
