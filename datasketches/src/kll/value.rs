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

use crate::codec::BytesReader;
use crate::codec::BytesWriter;
use crate::codec::assert::insufficient_data;
use crate::common::NonNanFloat;
use crate::error::Error;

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

    /// Appends the encoding of this value to `writer`.
    fn serialize_value(&self, writer: &mut BytesWriter);

    /// Decodes one value from `reader`, advancing it past the bytes consumed.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the value is truncated or malformed.
    fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error>;
}

impl KllValue for NonNanFloat<f32> {
    const MIN_SERIALIZED_SIZE: usize = size_of::<f32>();

    fn serialized_size(&self) -> usize {
        size_of::<f32>()
    }

    fn serialize_value(&self, writer: &mut BytesWriter) {
        writer.write_f32_le(**self);
    }

    fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        let value = reader
            .read_f32_le()
            .map_err(insufficient_data("KLL f32 item"))?;
        Self::new(value).map_err(|_| Error::deserial("KLL float must not be NaN"))
    }
}

impl KllValue for NonNanFloat<f64> {
    const MIN_SERIALIZED_SIZE: usize = size_of::<f64>();

    fn serialized_size(&self) -> usize {
        size_of::<f64>()
    }

    fn serialize_value(&self, writer: &mut BytesWriter) {
        writer.write_f64_le(**self);
    }

    fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        let value = reader
            .read_f64_le()
            .map_err(insufficient_data("KLL f64 item"))?;
        Self::new(value).map_err(|_| Error::deserial("KLL float must not be NaN"))
    }
}

impl KllValue for i64 {
    const MIN_SERIALIZED_SIZE: usize = 8;

    fn serialized_size(&self) -> usize {
        8
    }

    fn serialize_value(&self, writer: &mut BytesWriter) {
        writer.write_i64_le(*self);
    }

    fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        reader
            .read_i64_le()
            .map_err(insufficient_data("KLL i64 item"))
    }
}

impl KllValue for String {
    const MIN_SERIALIZED_SIZE: usize = 4;

    fn serialized_size(&self) -> usize {
        4 + self.len()
    }

    fn serialize_value(&self, writer: &mut BytesWriter) {
        writer.write_u32_le(self.len() as u32);
        writer.write_slice(self.as_bytes());
    }

    fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        let len = reader
            .read_u32_le()
            .map_err(insufficient_data("KLL string length"))? as usize;
        let value = reader
            .read_slice(len)
            .map_err(insufficient_data("KLL string payload"))?;
        let value = std::str::from_utf8(value)
            .map_err(|error| Error::deserial(format!("invalid UTF-8 string: {error}")))?
            .to_owned();
        Ok(value)
    }
}
