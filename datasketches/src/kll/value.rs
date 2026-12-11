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

use std::cmp::Ordering;
use std::fmt;
use std::mem::size_of;
use std::ops::Deref;

use crate::error::Error;

/// A non-NaN floating-point adapter for [`KllSketch`](crate::kll::KllSketch).
///
/// KLL requires a totally ordered item domain, while primitive floats are unordered in the
/// presence of NaN. Construction therefore rejects NaN. Other values retain their numerical
/// order: signed zeros compare equal and infinities are allowed.
///
/// The inner float is available through [`into_inner`](Self::into_inner) or immutable
/// dereferencing.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, PartialOrd)]
pub struct KllFloat<T>(T);

impl<T> KllFloat<T> {
    /// Returns the wrapped floating-point value.
    #[inline(always)]
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> Deref for KllFloat<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T: fmt::Debug> fmt::Debug for KllFloat<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl<T: fmt::Display> fmt::Display for KllFloat<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl KllFloat<f32> {
    /// Creates a non-NaN KLL value.
    ///
    /// # Errors
    ///
    /// Returns an error if `value` is NaN.
    #[inline(always)]
    pub fn new(value: f32) -> Result<Self, Error> {
        if value.is_nan() {
            Err(Error::invalid_argument("KLL float must not be NaN"))
        } else {
            Ok(Self(value))
        }
    }
}

impl Eq for KllFloat<f32> {}

impl Ord for KllFloat<f32> {
    #[inline(always)]
    fn cmp(&self, other: &Self) -> Ordering {
        // `KllFloat::new` rejects NaN, so `<` and `>` define the same total order as
        // `partial_cmp` (including `-0.0 == 0.0`) without emitting an unreachable NaN panic
        // branch in `Ord::cmp` callers.
        if self.0 < other.0 {
            Ordering::Less
        } else if self.0 > other.0 {
            Ordering::Greater
        } else {
            Ordering::Equal
        }
    }
}

impl KllFloat<f64> {
    /// Creates a non-NaN KLL value.
    ///
    /// # Errors
    ///
    /// Returns an error if `value` is NaN.
    #[inline(always)]
    pub fn new(value: f64) -> Result<Self, Error> {
        if value.is_nan() {
            Err(Error::invalid_argument("KLL float must not be NaN"))
        } else {
            Ok(Self(value))
        }
    }
}

impl Eq for KllFloat<f64> {}

impl Ord for KllFloat<f64> {
    #[inline(always)]
    fn cmp(&self, other: &Self) -> Ordering {
        // Same non-NaN total order as `KllFloat<f32>::cmp`.
        if self.0 < other.0 {
            Ordering::Less
        } else if self.0 > other.0 {
            Ordering::Greater
        } else {
            Ordering::Equal
        }
    }
}

/// Defines the compact binary representation of a KLL item.
///
/// This trait is required only for serialization. In-memory KLL operations support any cloneable,
/// totally ordered item type. The encoded representation must preserve that ordering across a
/// round trip.
pub trait KllValue: Clone {
    /// Minimum number of bytes required to encode one value.
    const MIN_SERIALIZED_SIZE: usize;

    /// Returns the encoded size of this value in bytes.
    fn serialized_size(&self) -> usize;

    /// Appends the encoding of this value to `buf`.
    fn serialize_value(&self, buf: &mut Vec<u8>);

    /// Decodes one value from the front of `bytes` and returns `(value, remaining)`.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the value is truncated or malformed.
    fn deserialize_value(bytes: &[u8]) -> Result<(Self, &[u8]), Error>;
}

impl KllValue for KllFloat<f32> {
    const MIN_SERIALIZED_SIZE: usize = size_of::<f32>();

    fn serialized_size(&self) -> usize {
        size_of::<f32>()
    }

    fn serialize_value(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&self.to_le_bytes());
    }

    fn deserialize_value(bytes: &[u8]) -> Result<(Self, &[u8]), Error> {
        let (value, rest) = bytes
            .split_first_chunk::<4>()
            .ok_or_else(|| Error::insufficient_data("KLL f32 item"))?;
        let item = Self::new(f32::from_le_bytes(*value))
            .map_err(|_| Error::deserial("KLL float must not be NaN"))?;
        Ok((item, rest))
    }
}

impl KllValue for KllFloat<f64> {
    const MIN_SERIALIZED_SIZE: usize = size_of::<f64>();

    fn serialized_size(&self) -> usize {
        size_of::<f64>()
    }

    fn serialize_value(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&self.to_le_bytes());
    }

    fn deserialize_value(bytes: &[u8]) -> Result<(Self, &[u8]), Error> {
        let (value, rest) = bytes
            .split_first_chunk::<8>()
            .ok_or_else(|| Error::insufficient_data("KLL f64 item"))?;
        let item = Self::new(f64::from_le_bytes(*value))
            .map_err(|_| Error::deserial("KLL float must not be NaN"))?;
        Ok((item, rest))
    }
}

impl KllValue for i64 {
    const MIN_SERIALIZED_SIZE: usize = 8;

    fn serialized_size(&self) -> usize {
        8
    }

    fn serialize_value(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&self.to_le_bytes());
    }

    fn deserialize_value(bytes: &[u8]) -> Result<(Self, &[u8]), Error> {
        let (value, rest) = bytes
            .split_first_chunk::<8>()
            .ok_or_else(|| Error::insufficient_data("KLL i64 item"))?;
        Ok((i64::from_le_bytes(*value), rest))
    }
}

impl KllValue for String {
    const MIN_SERIALIZED_SIZE: usize = 4;

    fn serialized_size(&self) -> usize {
        4 + self.len()
    }

    fn serialize_value(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&(self.len() as u32).to_le_bytes());
        buf.extend_from_slice(self.as_bytes());
    }

    fn deserialize_value(bytes: &[u8]) -> Result<(Self, &[u8]), Error> {
        let (length, payload) = bytes
            .split_first_chunk::<4>()
            .ok_or_else(|| Error::insufficient_data("KLL string length"))?;
        let len = u32::from_le_bytes(*length) as usize;
        let (value, rest) = payload.split_at_checked(len).ok_or_else(|| {
            Error::insufficient_data_of(
                "KLL string payload",
                format_args!("expected {len} bytes, got {}", payload.len()),
            )
        })?;
        let value = std::str::from_utf8(value)
            .map_err(|error| Error::deserial(format!("invalid UTF-8 string: {error}")))?
            .to_owned();
        Ok((value, rest))
    }
}
