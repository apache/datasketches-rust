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

mod sealed {
    use super::*;

    pub trait Sealed: Sized {
        #[cfg(any(
            feature = "aod",
            feature = "bloom",
            feature = "countmin",
            feature = "cpc",
            feature = "ddsketch",
            feature = "density",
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
        fn decode<T>(
            self,
            name: &'static str,
            f: impl FnOnce(&mut SketchSlice<'_>) -> Result<T, Error>,
        ) -> Result<T, Error> {
            self.decode_with_eof(name, |cursor, _| f(cursor))
        }

        #[cfg(any(
            feature = "aod",
            feature = "bloom",
            feature = "countmin",
            feature = "cpc",
            feature = "ddsketch",
            feature = "density",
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
        fn decode_with_eof<T>(
            self,
            name: &'static str,
            f: impl FnOnce(&mut SketchSlice<'_>, bool) -> Result<T, Error>,
        ) -> Result<T, Error>;

        fn as_whole_slice(&self) -> Option<&[u8]>;
    }

    macro_rules! whole_slice_methods {
        () => {
            #[cfg(any(
                feature = "aod",
                feature = "bloom",
                feature = "countmin",
                feature = "cpc",
                feature = "ddsketch",
                feature = "density",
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
            fn decode_with_eof<T>(
                self,
                name: &'static str,
                f: impl FnOnce(&mut SketchSlice<'_>, bool) -> Result<T, Error>,
            ) -> Result<T, Error> {
                let mut cursor = SketchSlice::new(self);
                let value = f(&mut cursor, true)?;
                super::super::assert::ensure_consumed(&cursor, name)?;
                Ok(value)
            }

            fn as_whole_slice(&self) -> Option<&[u8]> {
                Some(*self)
            }
        };
    }

    impl Sealed for &[u8] {
        whole_slice_methods!();
    }

    impl Sealed for &Vec<u8> {
        whole_slice_methods!();
    }

    impl<const N: usize> Sealed for &[u8; N] {
        whole_slice_methods!();
    }

    impl Sealed for &mut SketchSlice<'_> {
        #[cfg(any(
            feature = "aod",
            feature = "bloom",
            feature = "countmin",
            feature = "cpc",
            feature = "ddsketch",
            feature = "density",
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
        fn decode_with_eof<T>(
            self,
            _name: &'static str,
            f: impl FnOnce(&mut SketchSlice<'_>, bool) -> Result<T, Error>,
        ) -> Result<T, Error> {
            let mut cursor = *self;
            let value = f(&mut cursor, false)?;
            *self = cursor;
            Ok(value)
        }

        fn as_whole_slice(&self) -> Option<&[u8]> {
            None
        }
    }
}

/// A sealed input for whole-slice or single-frame decoding.
///
/// `&[u8]`, `&Vec<u8>`, and `&[u8; N]` require a complete image and reject trailing bytes.
/// `&mut SketchSlice<'_>` decodes one frame, advancing the cursor on success and leaving it
/// unchanged on error.
pub trait DecodeInput: sealed::Sealed {}

impl DecodeInput for &[u8] {}
impl DecodeInput for &Vec<u8> {}
impl<const N: usize> DecodeInput for &[u8; N] {}
impl DecodeInput for &mut SketchSlice<'_> {}

/// A sealed whole-slice input that rejects trailing bytes.
///
/// Only `&[u8]`, `&Vec<u8>`, and `&[u8; N]` implement this trait. Cursor inputs are excluded.
pub trait WholeSliceInput: DecodeInput {}

impl WholeSliceInput for &[u8] {}
impl WholeSliceInput for &Vec<u8> {}
impl<const N: usize> WholeSliceInput for &[u8; N] {}

#[cfg(any(
    feature = "aod",
    feature = "bloom",
    feature = "countmin",
    feature = "cpc",
    feature = "ddsketch",
    feature = "density",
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
pub(crate) fn decode_input<I: DecodeInput, T>(
    input: I,
    name: &'static str,
    f: impl FnOnce(&mut SketchSlice<'_>) -> Result<T, Error>,
) -> Result<T, Error> {
    input.decode(name, f)
}

#[cfg(any(
    feature = "aod",
    feature = "bloom",
    feature = "countmin",
    feature = "cpc",
    feature = "ddsketch",
    feature = "density",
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
pub(crate) fn decode_input_with_eof<I: DecodeInput, T>(
    input: I,
    name: &'static str,
    f: impl FnOnce(&mut SketchSlice<'_>, bool) -> Result<T, Error>,
) -> Result<T, Error> {
    input.decode_with_eof(name, f)
}

#[allow(dead_code)]
pub(crate) fn whole_slice<I: WholeSliceInput>(input: &I) -> &[u8] {
    try_whole_slice(input).expect("WholeSliceInput always provides a byte slice")
}

#[allow(dead_code)]
pub(crate) fn try_whole_slice<I: DecodeInput>(input: &I) -> Option<&[u8]> {
    input.as_whole_slice()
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
#[derive(Debug, Clone, Copy)]
pub struct SeededDeserializer<I> {
    #[allow(dead_code)] // Only seeded sketch decoders consume the input.
    input: I,
    seed: u64,
}

impl<I> SeededDeserializer<I> {
    /// Creates a deserializer using `seed` to decode `input`.
    ///
    /// See [`DecodeInput`] for strict whole-slice and transactional single-frame input forms.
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
