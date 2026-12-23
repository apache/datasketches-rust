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

#![deny(missing_docs)]

use std::io;
use std::io::Read;

use crate::codec::Value;
use crate::error::Error;

#[cold]
#[inline(never)]
fn insufficient_bytes(expected: usize, actual: usize) -> Error {
    Error::insufficient_data(format_args!("expected {expected} bytes, got {actual}"))
}

/// A cursor for reading binary values from a borrowed byte slice.
///
/// Inherent read methods return [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData)
/// and leave the cursor unchanged if the remaining slice is too short.
#[derive(Debug, Clone)]
pub struct BytesReader<'a> {
    slice: &'a [u8],
}

impl<'a> BytesReader<'a> {
    /// Creates a new `BytesReader` from the given byte slice.
    #[inline]
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { slice: bytes }
    }

    #[cfg(any(feature = "ddsketch", feature = "uddsketch"))]
    #[inline(always)]
    pub(super) fn slice_mut(&mut self) -> &mut &'a [u8] {
        &mut self.slice
    }

    /// Advances the position of the slice by `n` bytes.
    ///
    /// # Panics
    ///
    /// Panics if `n > self.len()`.
    #[inline]
    pub fn advance(&mut self, n: usize) {
        self.slice = &self.slice[n..];
    }

    /// Returns the not-yet-read portion of the underlying slice.
    ///
    /// Useful for handing the remaining bytes to a variable-length decoder that reports how many
    /// bytes it consumed; pair it with [`advance`](Self::advance).
    #[inline]
    pub fn remaining(&self) -> &'a [u8] {
        self.slice
    }

    /// Returns the number of unread bytes.
    #[inline]
    pub fn len(&self) -> usize {
        self.slice.len()
    }

    /// Returns whether all bytes have been consumed.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.slice.is_empty()
    }

    /// Borrows the next `len` bytes and advances the cursor.
    #[inline]
    pub fn read_slice(&mut self, len: usize) -> Result<&'a [u8], Error> {
        let (bytes, rest) = self
            .slice
            .split_at_checked(len)
            .ok_or_else(|| insufficient_bytes(len, self.len()))?;
        self.slice = rest;
        Ok(bytes)
    }

    #[inline]
    fn read_chunk<const N: usize>(&mut self) -> Result<[u8; N], Error> {
        let (bytes, rest) = self
            .slice
            .split_first_chunk::<N>()
            .ok_or_else(|| insufficient_bytes(N, self.len()))?;
        self.slice = rest;
        Ok(*bytes)
    }

    /// Reads exactly `buf.len()` bytes from the slice into `buf`.
    #[inline]
    pub fn read_exact(&mut self, buf: &mut [u8]) -> Result<(), Error> {
        buf.copy_from_slice(self.read_slice(buf.len())?);
        Ok(())
    }

    /// Reads a single byte from the slice and returns it as a `u8`.
    #[inline]
    pub fn read_u8(&mut self) -> Result<u8, Error> {
        Ok(u8::from_le_bytes(self.read_chunk()?))
    }

    /// Reads a single byte from the slice and returns it as an `i8`.
    #[inline]
    pub fn read_i8(&mut self) -> Result<i8, Error> {
        Ok(i8::from_le_bytes(self.read_chunk()?))
    }

    /// Reads a 16-bit unsigned integer from the slice in little-endian byte order.
    #[inline]
    pub fn read_u16_le(&mut self) -> Result<u16, Error> {
        Ok(u16::from_le_bytes(self.read_chunk()?))
    }

    /// Reads a 16-bit unsigned integer from the slice in big-endian byte order.
    #[inline]
    pub fn read_u16_be(&mut self) -> Result<u16, Error> {
        Ok(u16::from_be_bytes(self.read_chunk()?))
    }

    /// Reads a 16-bit signed integer from the slice in little-endian byte order.
    #[inline]
    pub fn read_i16_le(&mut self) -> Result<i16, Error> {
        Ok(i16::from_le_bytes(self.read_chunk()?))
    }

    /// Reads a 16-bit signed integer from the slice in big-endian byte order.
    #[inline]
    pub fn read_i16_be(&mut self) -> Result<i16, Error> {
        Ok(i16::from_be_bytes(self.read_chunk()?))
    }

    /// Reads a 32-bit unsigned integer from the slice in little-endian byte order.
    #[inline]
    pub fn read_u32_le(&mut self) -> Result<u32, Error> {
        Ok(u32::from_le_bytes(self.read_chunk()?))
    }

    /// Reads a 32-bit unsigned integer from the slice in big-endian byte order.
    #[inline]
    pub fn read_u32_be(&mut self) -> Result<u32, Error> {
        Ok(u32::from_be_bytes(self.read_chunk()?))
    }

    /// Reads a 32-bit signed integer from the slice in little-endian byte order.
    #[inline]
    pub fn read_i32_le(&mut self) -> Result<i32, Error> {
        Ok(i32::from_le_bytes(self.read_chunk()?))
    }

    /// Reads a 32-bit signed integer from the slice in big-endian byte order.
    #[inline]
    pub fn read_i32_be(&mut self) -> Result<i32, Error> {
        Ok(i32::from_be_bytes(self.read_chunk()?))
    }

    /// Reads a 64-bit unsigned integer from the slice in little-endian byte order.
    #[inline]
    pub fn read_u64_le(&mut self) -> Result<u64, Error> {
        Ok(u64::from_le_bytes(self.read_chunk()?))
    }

    /// Reads a 64-bit unsigned integer from the slice in big-endian byte order.
    #[inline]
    pub fn read_u64_be(&mut self) -> Result<u64, Error> {
        Ok(u64::from_be_bytes(self.read_chunk()?))
    }

    /// Reads a 64-bit signed integer from the slice in little-endian byte order.
    #[inline]
    pub fn read_i64_le(&mut self) -> Result<i64, Error> {
        Ok(i64::from_le_bytes(self.read_chunk()?))
    }

    /// Reads a 64-bit signed integer from the slice in big-endian byte order.
    #[inline]
    pub fn read_i64_be(&mut self) -> Result<i64, Error> {
        Ok(i64::from_be_bytes(self.read_chunk()?))
    }

    /// Reads a 32-bit floating-point number from the slice in little-endian byte order.
    #[inline]
    pub fn read_f32_le(&mut self) -> Result<f32, Error> {
        Ok(f32::from_le_bytes(self.read_chunk()?))
    }

    /// Reads a 32-bit floating-point number from the slice in big-endian byte order.
    #[inline]
    pub fn read_f32_be(&mut self) -> Result<f32, Error> {
        Ok(f32::from_be_bytes(self.read_chunk()?))
    }

    /// Reads a 64-bit floating-point number from the slice in little-endian byte order.
    #[inline]
    pub fn read_f64_le(&mut self) -> Result<f64, Error> {
        Ok(f64::from_le_bytes(self.read_chunk()?))
    }

    /// Reads a 64-bit floating-point number from the slice in big-endian byte order.
    #[inline]
    pub fn read_f64_be(&mut self) -> Result<f64, Error> {
        Ok(f64::from_be_bytes(self.read_chunk()?))
    }
}

impl<'a> From<&'a [u8]> for BytesReader<'a> {
    fn from(bytes: &'a [u8]) -> Self {
        Self::new(bytes)
    }
}

impl Read for BytesReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.slice.read(buf)
    }

    fn read_exact(&mut self, buf: &mut [u8]) -> io::Result<()> {
        self.slice.read_exact(buf)
    }
}

impl BytesReader<'_> {
    // Budget initial storage separately from wire validation. An empty String expands from
    // four bytes to 24 on a 64-bit target. Larger custom items can grow the vector as they decode.
    #[allow(dead_code)]
    pub(crate) fn initial_capacity<T>(&self, count: usize) -> usize {
        const MAX_INITIAL_EXPANSION: usize = 8;
        let budget = self
            .len()
            .saturating_mul(MAX_INITIAL_EXPANSION)
            .min(isize::MAX as usize);
        count.min(budget / size_of::<T>().max(1))
    }

    #[allow(dead_code)]
    pub(crate) fn read_values<T: Value>(&mut self, count: usize) -> Result<Vec<T>, Error> {
        let mut values = Vec::with_capacity(self.initial_capacity::<T>(count));
        for index in 0..count {
            let item = T::decode(self).map_err(|error| error.with_context("item index", index))?;
            values.push(item);
        }
        Ok(values)
    }

    /// Checks that the decoder consumed the entire sketch image.
    #[allow(dead_code)]
    pub(crate) fn ensure_consumed(&self, context: &str) -> Result<(), Error> {
        let trailing = self.len();
        if trailing != 0 {
            return Err(Error::deserial(format!(
                "expected end of {context} image, found {trailing} trailing bytes"
            )));
        }
        Ok(())
    }

    #[allow(dead_code)]
    pub(crate) fn decode_complete<T>(
        bytes: &[u8],
        context: &str,
        f: impl FnOnce(&mut BytesReader<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut reader = BytesReader::new(bytes);
        let value = f(&mut reader)?;
        reader.ensure_consumed(context)?;
        Ok(value)
    }

    #[allow(dead_code)] // unused when no self-delimiting sketch feature is enabled
    pub(crate) fn decode_frame<T>(
        bytes: &[u8],
        f: impl FnOnce(&mut BytesReader<'_>) -> Result<T, Error>,
    ) -> Result<(T, &[u8]), Error> {
        let mut reader = BytesReader::new(bytes);
        let value = f(&mut reader)?;
        Ok((value, reader.remaining()))
    }
}
