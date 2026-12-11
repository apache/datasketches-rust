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

use std::hash::Hash;

use crate::error::Error;

/// Serialization version.
pub const SERIAL_VERSION: u8 = 1;

/// Preamble longs for a sketch with zero stream weight.
pub const PREAMBLE_LONGS_EMPTY: u8 = 1;
/// Preamble longs for a sketch with positive stream weight, even if it retains no items.
pub const PREAMBLE_LONGS_NONEMPTY: u8 = 4;

/// Empty flag mask (both bits for compatibility).
pub const EMPTY_FLAG_MASK: u8 = 5;

/// Trait for serializing and deserializing frequent item values.
pub trait FrequentItemValue: Sized + Eq + Hash {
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

impl FrequentItemValue for String {
    fn serialized_size(&self) -> usize {
        size_of::<u32>() + self.len()
    }

    fn serialize_value(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&(self.len() as u32).to_le_bytes());
        buf.extend_from_slice(self.as_bytes());
    }

    fn deserialize_value(bytes: &[u8]) -> Result<(Self, &[u8]), Error> {
        let (length, payload) = bytes
            .split_first_chunk::<4>()
            .ok_or_else(|| Error::insufficient_data("string item length"))?;
        let len = u32::from_le_bytes(*length) as usize;
        let (value, rest) = payload.split_at_checked(len).ok_or_else(|| {
            Error::insufficient_data_of(
                "string item payload",
                format_args!("expected {len} bytes, got {}", payload.len()),
            )
        })?;
        let value = std::str::from_utf8(value)
            .map(str::to_owned)
            .map_err(|_| Error::deserial("invalid UTF-8 string payload"))?;
        Ok((value, rest))
    }
}

macro_rules! impl_primitive {
    ($name:ty) => {
        impl FrequentItemValue for $name {
            fn serialized_size(&self) -> usize {
                size_of::<$name>()
            }

            fn serialize_value(&self, buf: &mut Vec<u8>) {
                buf.extend_from_slice(&self.to_le_bytes());
            }

            fn deserialize_value(bytes: &[u8]) -> Result<(Self, &[u8]), Error> {
                let (value, rest) = bytes
                    .split_first_chunk::<{ size_of::<$name>() }>()
                    .ok_or_else(|| Error::insufficient_data(concat!(stringify!($name), " item")))?;
                Ok((Self::from_le_bytes(*value), rest))
            }
        }
    };
}

impl_primitive!(i64);
impl_primitive!(u64);
