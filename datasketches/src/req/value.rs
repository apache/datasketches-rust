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

//! REQ item types and serialization.

use std::mem::size_of;

use crate::codec::BytesReader;
use crate::codec::BytesWriter;
use crate::codec::assert::insufficient_data;
use crate::common::NonNanFloat;
use crate::error::Error;

/// Binary serialization for REQ items.
///
/// This trait is not required for in-memory sketch operations. Implement it only when a custom
/// item type must be used with [`ReqSketch::serialize`](crate::req::ReqSketch::serialize) and
/// [`ReqSketch::deserialize`](crate::req::ReqSketch::deserialize). The encoded form must preserve
/// the item's ordering across a round trip.
pub trait ReqValue: Sized {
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

impl ReqValue for i32 {
    fn serialized_size(&self) -> usize {
        size_of::<Self>()
    }

    fn serialize_value(&self, writer: &mut BytesWriter) {
        writer.write_i32_le(*self);
    }

    fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        reader
            .read_i32_le()
            .map_err(insufficient_data("failed to read i32 from REQ sketch"))
    }
}

impl ReqValue for i64 {
    fn serialized_size(&self) -> usize {
        size_of::<Self>()
    }

    fn serialize_value(&self, writer: &mut BytesWriter) {
        writer.write_i64_le(*self);
    }

    fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        reader
            .read_i64_le()
            .map_err(insufficient_data("failed to read i64 from REQ sketch"))
    }
}

impl ReqValue for u32 {
    fn serialized_size(&self) -> usize {
        size_of::<Self>()
    }

    fn serialize_value(&self, writer: &mut BytesWriter) {
        writer.write_u32_le(*self);
    }

    fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        reader
            .read_u32_le()
            .map_err(insufficient_data("failed to read u32 from REQ sketch"))
    }
}

impl ReqValue for u64 {
    fn serialized_size(&self) -> usize {
        size_of::<Self>()
    }

    fn serialize_value(&self, writer: &mut BytesWriter) {
        writer.write_u64_le(*self);
    }

    fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        reader
            .read_u64_le()
            .map_err(insufficient_data("failed to read u64 from REQ sketch"))
    }
}

impl ReqValue for NonNanFloat<f32> {
    fn serialized_size(&self) -> usize {
        size_of::<Self>()
    }

    fn serialize_value(&self, writer: &mut BytesWriter) {
        writer.write_f32_le(**self);
    }

    fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        let value = reader
            .read_f32_le()
            .map_err(insufficient_data("failed to read f32 from REQ sketch"))?;
        Self::new(value).map_err(|_| Error::deserial("REQ float must not be NaN"))
    }
}

impl ReqValue for NonNanFloat<f64> {
    fn serialized_size(&self) -> usize {
        size_of::<Self>()
    }

    fn serialize_value(&self, writer: &mut BytesWriter) {
        writer.write_f64_le(**self);
    }

    fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        let value = reader
            .read_f64_le()
            .map_err(insufficient_data("failed to read f64 from REQ sketch"))?;
        Self::new(value).map_err(|_| Error::deserial("REQ float must not be NaN"))
    }
}
