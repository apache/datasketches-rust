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

use crate::codec::BytesReader;
use crate::codec::BytesWriter;
use crate::common::NonNanFloat;
use crate::error::Error;

/// The binary representation of one sketch item or summary.
///
/// Implement [`encode`](Self::encode) and [`decode`](Self::decode) once to use the same encoding
/// across sketch families. Use a newtype for each distinct encoding of a domain type.
/// A round trip must preserve the equality and ordering used by the sketch.
///
/// The sketch determines how values are arranged in an image.
/// [`Deserializer`](crate::codec::Deserializer) and
/// [`FrameDeserializer`](crate::codec::FrameDeserializer) handle complete sketches and frames.
///
/// Built-in numbers use little-endian bytes. `f32` and `f64` preserve all bit patterns, while
/// [`NonNanFloat`] rejects NaN. A [`String`] uses a little-endian `u32` byte length followed by
/// UTF-8.
///
/// # Cross-language compatibility
///
/// DataSketches Java's `ArrayOfStringsSerDe` requires lengths to fit in an `i32`. Java's natural
/// string order compares UTF-16 code units. For ordered sketches, compare unsigned UTF-8 bytes
/// in Java to match Rust's `String` ordering.
///
/// # Examples
///
/// ```
/// use datasketches::codec::BytesReader;
/// use datasketches::codec::BytesWriter;
/// use datasketches::codec::Value;
/// use datasketches::error::Error;
///
/// #[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
/// struct Key(u64, String);
///
/// impl Value for Key {
///     fn encode(&self, writer: &mut BytesWriter) {
///         self.0.encode(writer);
///         self.1.encode(writer);
///     }
///
///     fn decode(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
///         Ok(Self(u64::decode(reader)?, String::decode(reader)?))
///     }
/// }
/// ```
pub trait Value: Sized {
    /// Appends one value to `writer`.
    ///
    /// # Panics
    ///
    /// Panics if encoding exceeds a length limit of the [`Value`] implementation
    /// (for example, a `String` longer than `u32::MAX` bytes).
    fn encode(&self, writer: &mut BytesWriter);

    /// Reads one value from `reader`, advancing past its encoding.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) for truncated or
    /// malformed values.
    fn decode(reader: &mut BytesReader<'_>) -> Result<Self, Error>;
}

macro_rules! impl_number {
    ($ty:ty, $write:ident, $read:ident) => {
        impl Value for $ty {
            #[inline]
            fn encode(&self, writer: &mut BytesWriter) {
                writer.$write(*self);
            }

            #[inline(always)]
            fn decode(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
                reader.$read()
            }
        }
    };
}

impl_number!(i32, write_i32_le, read_i32_le);
impl_number!(i64, write_i64_le, read_i64_le);
impl_number!(u32, write_u32_le, read_u32_le);
impl_number!(u64, write_u64_le, read_u64_le);
impl_number!(f32, write_f32_le, read_f32_le);
impl_number!(f64, write_f64_le, read_f64_le);

macro_rules! impl_non_nan_float {
    ($ty:ty) => {
        impl Value for NonNanFloat<$ty> {
            #[inline]
            fn encode(&self, writer: &mut BytesWriter) {
                self.into_inner().encode(writer);
            }

            #[inline(always)]
            fn decode(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
                Self::new(<$ty>::decode(reader)?)
                    .map_err(|_| Error::deserial("floating-point item must not be NaN"))
            }
        }
    };
}

impl_non_nan_float!(f32);
impl_non_nan_float!(f64);

impl Value for String {
    #[inline]
    fn encode(&self, writer: &mut BytesWriter) {
        let len = u32::try_from(self.len()).expect("string length exceeds u32::MAX");
        writer.write_u32_le(len);
        writer.write_slice(self.as_bytes());
    }

    #[inline]
    fn decode(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        let len = reader.read_u32_le()? as usize;
        let bytes = reader.read_slice(len)?;
        let text = std::str::from_utf8(bytes)
            .map_err(|error| Error::deserial(format!("invalid UTF-8 string: {error}")))?;
        Ok(text.to_owned())
    }
}
