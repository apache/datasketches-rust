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

use std::mem::size_of;

use crate::error::Error;
use crate::quantiles::float::QuantilesFloat;

/// Item encoding for Classic Quantiles sketches.
///
/// A round trip must preserve an item's ordering relative to other items.
///
/// Built-in numeric encodings are little-endian.
/// A `String` is encoded as a little-endian `u32` byte length followed by UTF-8 bytes.
///
/// # Panics
///
/// Sizing or encoding a `String` longer than `u32::MAX` bytes panics.
///
/// # Cross-language compatibility
///
/// For DataSketches Java's `ArrayOfStringsSerDe`, limit each string to `i32::MAX` bytes.
///
/// Java's natural string order compares UTF-16 code units.
/// In Java, use lexicographic order over unsigned UTF-8 bytes to match Rust's `String`.
pub trait QuantilesValue: Clone {
    /// Minimum encoded size in bytes.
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

impl QuantilesValue for QuantilesFloat<f32> {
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
            .ok_or_else(|| Error::insufficient_data("f32 item"))?;
        let item = Self::new(f32::from_le_bytes(*value))
            .map_err(|_| Error::deserial("floating-point item must not be NaN"))?;
        Ok((item, rest))
    }
}

impl QuantilesValue for QuantilesFloat<f64> {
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
            .ok_or_else(|| Error::insufficient_data("f64 item"))?;
        let item = Self::new(f64::from_le_bytes(*value))
            .map_err(|_| Error::deserial("floating-point item must not be NaN"))?;
        Ok((item, rest))
    }
}

impl QuantilesValue for i64 {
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
            .ok_or_else(|| Error::insufficient_data("i64 item"))?;
        Ok((i64::from_le_bytes(*value), rest))
    }
}

fn string_byte_length(value: &str) -> u32 {
    u32::try_from(value.len()).expect("string byte length exceeds u32::MAX")
}

impl QuantilesValue for String {
    const MIN_SERIALIZED_SIZE: usize = 4;

    fn serialized_size(&self) -> usize {
        Self::MIN_SERIALIZED_SIZE + string_byte_length(self) as usize
    }

    fn serialize_value(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&string_byte_length(self).to_le_bytes());
        buf.extend_from_slice(self.as_bytes());
    }

    fn deserialize_value(bytes: &[u8]) -> Result<(Self, &[u8]), Error> {
        let (length, payload) = bytes
            .split_first_chunk::<4>()
            .ok_or_else(|| Error::insufficient_data("string length"))?;
        let len = u32::from_le_bytes(*length) as usize;
        let (value, rest) = payload.split_at_checked(len).ok_or_else(|| {
            Error::insufficient_data_of(
                "string payload",
                format_args!("expected {len} bytes, got {}", payload.len()),
            )
        })?;
        let value = std::str::from_utf8(value)
            .map_err(|error| Error::deserial(format!("invalid UTF-8 string: {error}")))?
            .to_owned();
        Ok((value, rest))
    }
}
