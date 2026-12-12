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

use crate::codec::BytesReader;
use crate::codec::BytesWriter;
use crate::codec::assert::insufficient_data;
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
///
/// # Panics
///
/// Panics if sizing or encoding a `String` longer than `u32::MAX` bytes.
pub trait FrequentItemValue: Sized + Eq + Hash {
    /// Returns the encoded size of this value in bytes.
    fn serialized_size(&self) -> usize;

    /// Appends the encoding of this value to `writer`.
    fn serialize_value(&self, writer: &mut BytesWriter);

    /// Decodes one value from `reader`, advancing it past the bytes consumed.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the value is truncated or malformed.
    fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error>;
}

fn string_byte_length(value: &str) -> u32 {
    u32::try_from(value.len()).expect("string byte length exceeds u32::MAX")
}

impl FrequentItemValue for String {
    fn serialized_size(&self) -> usize {
        size_of::<u32>() + string_byte_length(self) as usize
    }

    fn serialize_value(&self, writer: &mut BytesWriter) {
        writer.write_u32_le(string_byte_length(self));
        writer.write_slice(self.as_bytes());
    }

    fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        let len = reader
            .read_u32_le()
            .map_err(insufficient_data("string item length"))? as usize;
        let value = reader
            .read_slice(len)
            .map_err(insufficient_data("string item payload"))?;
        let value = std::str::from_utf8(value)
            .map_err(|_| Error::deserial("invalid UTF-8 string payload"))?
            .to_owned();
        Ok(value)
    }
}

macro_rules! impl_primitive {
    ($name:ty, $write:ident, $read:ident) => {
        impl FrequentItemValue for $name {
            fn serialized_size(&self) -> usize {
                size_of::<$name>()
            }

            fn serialize_value(&self, writer: &mut BytesWriter) {
                writer.$write(*self);
            }

            fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
                reader
                    .$read()
                    .map_err(insufficient_data(concat!(stringify!($name), " item")))
            }
        }
    };
}

impl_primitive!(i64, write_i64_le, read_i64_le);
impl_primitive!(u64, write_u64_le, read_u64_le);
