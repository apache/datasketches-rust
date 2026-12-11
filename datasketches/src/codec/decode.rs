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

use std::io;
use std::io::Read;

use crate::error::Error;

/// A wrapper around a byte slice that provides methods for reading various types of data from it.
#[derive(Debug, Clone, Copy)]
pub struct SketchSlice<'a> {
    slice: &'a [u8],
}

impl<'a> SketchSlice<'a> {
    /// Creates a new `SketchSlice` from the given byte slice.
    #[inline]
    pub fn new(slice: &'a [u8]) -> Self {
        Self { slice }
    }

    /// Advances the position of the slice by `n` bytes.
    ///
    /// # Panics
    ///
    /// Panics if `n > self.remaining().len()`.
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

    /// Decodes one value and advances to the remaining bytes on success.
    #[inline]
    pub fn decode_with<T>(
        &mut self,
        f: impl FnOnce(&'a [u8]) -> Result<(T, &'a [u8]), Error>,
    ) -> Result<T, Error> {
        let (value, rest) = f(self.slice)?;
        self.slice = rest;
        Ok(value)
    }

    /// Returns whether all bytes have been consumed.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.slice.is_empty()
    }

    /// Reads exactly `buf.len()` bytes from the slice into `buf`.
    #[inline]
    pub fn read_exact(&mut self, buf: &mut [u8]) -> io::Result<()> {
        self.slice.read_exact(buf)
    }

    /// Reads a single byte from the slice and returns it as a `u8`.
    #[inline]
    pub fn read_u8(&mut self) -> io::Result<u8> {
        let mut buf = [0u8; 1];
        self.read_exact(&mut buf)?;
        Ok(buf[0])
    }

    /// Reads a single byte from the slice and returns it as an `i8`.
    #[inline]
    pub fn read_i8(&mut self) -> io::Result<i8> {
        let mut buf = [0u8; 1];
        self.read_exact(&mut buf)?;
        Ok(buf[0] as i8)
    }

    /// Reads a 16-bit unsigned integer from the slice in little-endian byte order.
    #[inline]
    pub fn read_u16_le(&mut self) -> io::Result<u16> {
        let mut buf = [0u8; 2];
        self.read_exact(&mut buf)?;
        Ok(u16::from_le_bytes(buf))
    }

    /// Reads a 16-bit unsigned integer from the slice in big-endian byte order.
    #[inline]
    pub fn read_u16_be(&mut self) -> io::Result<u16> {
        let mut buf = [0u8; 2];
        self.read_exact(&mut buf)?;
        Ok(u16::from_be_bytes(buf))
    }

    /// Reads a 16-bit signed integer from the slice in little-endian byte order.
    #[inline]
    pub fn read_i16_le(&mut self) -> io::Result<i16> {
        let mut buf = [0u8; 2];
        self.read_exact(&mut buf)?;
        Ok(i16::from_le_bytes(buf))
    }

    /// Reads a 16-bit signed integer from the slice in big-endian byte order.
    #[inline]
    pub fn read_i16_be(&mut self) -> io::Result<i16> {
        let mut buf = [0u8; 2];
        self.read_exact(&mut buf)?;
        Ok(i16::from_be_bytes(buf))
    }

    /// Reads a 32-bit unsigned integer from the slice in little-endian byte order.
    #[inline]
    pub fn read_u32_le(&mut self) -> io::Result<u32> {
        let mut buf = [0u8; 4];
        self.read_exact(&mut buf)?;
        Ok(u32::from_le_bytes(buf))
    }

    /// Reads a 32-bit unsigned integer from the slice in big-endian byte order.
    #[inline]
    pub fn read_u32_be(&mut self) -> io::Result<u32> {
        let mut buf = [0u8; 4];
        self.read_exact(&mut buf)?;
        Ok(u32::from_be_bytes(buf))
    }

    /// Reads a 32-bit signed integer from the slice in little-endian byte order.
    #[inline]
    pub fn read_i32_le(&mut self) -> io::Result<i32> {
        let mut buf = [0u8; 4];
        self.read_exact(&mut buf)?;
        Ok(i32::from_le_bytes(buf))
    }

    /// Reads a 32-bit signed integer from the slice in big-endian byte order.
    #[inline]
    pub fn read_i32_be(&mut self) -> io::Result<i32> {
        let mut buf = [0u8; 4];
        self.read_exact(&mut buf)?;
        Ok(i32::from_be_bytes(buf))
    }

    /// Reads a 64-bit unsigned integer from the slice in little-endian byte order.
    #[inline]
    pub fn read_u64_le(&mut self) -> io::Result<u64> {
        let mut buf = [0u8; 8];
        self.read_exact(&mut buf)?;
        Ok(u64::from_le_bytes(buf))
    }

    /// Reads a 64-bit unsigned integer from the slice in big-endian byte order.
    #[inline]
    pub fn read_u64_be(&mut self) -> io::Result<u64> {
        let mut buf = [0u8; 8];
        self.read_exact(&mut buf)?;
        Ok(u64::from_be_bytes(buf))
    }

    /// Reads a 64-bit signed integer from the slice in little-endian byte order.
    #[inline]
    pub fn read_i64_le(&mut self) -> io::Result<i64> {
        let mut buf = [0u8; 8];
        self.read_exact(&mut buf)?;
        Ok(i64::from_le_bytes(buf))
    }

    /// Reads a 64-bit signed integer from the slice in big-endian byte order.
    #[inline]
    pub fn read_i64_be(&mut self) -> io::Result<i64> {
        let mut buf = [0u8; 8];
        self.read_exact(&mut buf)?;
        Ok(i64::from_be_bytes(buf))
    }

    /// Reads a 32-bit floating-point number from the slice in little-endian byte order.
    #[inline]
    pub fn read_f32_le(&mut self) -> io::Result<f32> {
        let mut buf = [0u8; 4];
        self.read_exact(&mut buf)?;
        Ok(f32::from_le_bytes(buf))
    }

    /// Reads a 32-bit floating-point number from the slice in big-endian byte order.
    #[inline]
    pub fn read_f32_be(&mut self) -> io::Result<f32> {
        let mut buf = [0u8; 4];
        self.read_exact(&mut buf)?;
        Ok(f32::from_be_bytes(buf))
    }

    /// Reads a 64-bit floating-point number from the slice in little-endian byte order.
    #[inline]
    pub fn read_f64_le(&mut self) -> io::Result<f64> {
        let mut buf = [0u8; 8];
        self.read_exact(&mut buf)?;
        Ok(f64::from_le_bytes(buf))
    }

    /// Reads a 64-bit floating-point number from the slice in big-endian byte order.
    #[inline]
    pub fn read_f64_be(&mut self) -> io::Result<f64> {
        let mut buf = [0u8; 8];
        self.read_exact(&mut buf)?;
        Ok(f64::from_be_bytes(buf))
    }
}
