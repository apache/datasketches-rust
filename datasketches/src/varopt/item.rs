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

use std::str;

use crate::codec::BytesReader;
use crate::codec::BytesWriter;
use crate::codec::assert::insufficient_data;
use crate::error::Error;

/// Item encoding for VarOpt sketches and unions.
///
/// Each encoded item must occupy at least one byte.
/// When items are encoded back to back, the decoder must consume exactly one item per call.
///
/// Built-in numeric encodings are little-endian.
/// A `String` is encoded as a little-endian `u32` byte length followed by UTF-8 bytes.
///
/// # Cross-language compatibility
///
/// DataSketches Java's `ArrayOfStringsSerDe` reads the byte length as a signed 32-bit integer.
/// Limit each string to `i32::MAX` UTF-8 bytes when exchanging data with Java.
pub trait VarOptItem: Sized {
    /// Appends the encoding of this value to `writer`.
    ///
    /// # Panics
    ///
    /// Panics if the item is a `String` longer than `u32::MAX` bytes.
    fn serialize_value(&self, writer: &mut BytesWriter);

    /// Decodes one value from `reader` and advances the cursor past its encoding.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the value is truncated or malformed.
    fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error>;
}

macro_rules! impl_varopt_item {
    ($type:ty, $write:ident, $read:ident) => {
        impl VarOptItem for $type {
            fn serialize_value(&self, writer: &mut BytesWriter) {
                writer.$write(*self);
            }

            fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
                reader
                    .$read()
                    .map_err(insufficient_data(concat!(stringify!($type), " item")))
            }
        }
    };
}

impl_varopt_item!(u8, write_u8, read_u8);
impl_varopt_item!(i8, write_i8, read_i8);
impl_varopt_item!(u16, write_u16_le, read_u16_le);
impl_varopt_item!(i16, write_i16_le, read_i16_le);
impl_varopt_item!(u32, write_u32_le, read_u32_le);
impl_varopt_item!(i32, write_i32_le, read_i32_le);
impl_varopt_item!(u64, write_u64_le, read_u64_le);
impl_varopt_item!(i64, write_i64_le, read_i64_le);
impl_varopt_item!(f32, write_f32_le, read_f32_le);
impl_varopt_item!(f64, write_f64_le, read_f64_le);

impl VarOptItem for String {
    fn serialize_value(&self, writer: &mut BytesWriter) {
        let len = u32::try_from(self.len()).expect("VarOpt string length exceeds u32::MAX");
        writer.write_u32_le(len);
        writer.write_slice(self.as_bytes());
    }

    fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        let len = reader
            .read_u32_le()
            .map_err(insufficient_data("string item length"))? as usize;
        let payload = reader
            .read_slice(len)
            .map_err(insufficient_data("string item payload"))?;
        let item = str::from_utf8(payload)
            .map_err(|_| Error::deserial("invalid UTF-8 string payload"))?
            .to_owned();
        Ok(item)
    }
}
