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

/// A growable byte buffer for writing binary values.
#[derive(Debug, Clone, Default)]
pub struct BytesWriter {
    bytes: Vec<u8>,
}

impl BytesWriter {
    /// Creates an empty writer.
    #[inline]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of bytes in the buffer.
    #[inline]
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Returns whether the buffer is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// Returns the current contents of the buffer.
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    /// Creates an empty `BytesWriter` with at least the specified capacity.
    #[inline]
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(capacity),
        }
    }

    // Use the in-memory width as a reservation estimate. Variable-length encodings
    // can grow the buffer without a separate pass over the values.
    #[allow(dead_code)]
    pub(crate) fn with_capacity_for<T>(fixed_bytes: usize, num_values: usize) -> Self {
        Self::with_capacity(fixed_bytes.saturating_add(num_values.saturating_mul(size_of::<T>())))
    }

    /// Returns the underlying `Vec<u8>`, consuming the `BytesWriter`.
    #[inline]
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    /// Returns a mutable reference to the underlying byte buffer.
    #[inline]
    pub fn as_mut_vec(&mut self) -> &mut Vec<u8> {
        &mut self.bytes
    }

    /// Writes the given byte slice to the `BytesWriter`.
    #[inline]
    pub fn write_slice(&mut self, buf: &[u8]) {
        self.bytes.extend_from_slice(buf);
    }

    /// Writes a single byte to the `BytesWriter`.
    #[inline]
    pub fn write_u8(&mut self, n: u8) {
        self.write_slice(&n.to_le_bytes());
    }

    /// Writes a single byte to the `BytesWriter`.
    #[inline]
    pub fn write_i8(&mut self, n: i8) {
        self.write_slice(&n.to_le_bytes());
    }

    /// Writes a 16-bit unsigned integer to the `BytesWriter` in little-endian byte order.
    #[inline]
    pub fn write_u16_le(&mut self, n: u16) {
        self.write_slice(&n.to_le_bytes());
    }

    /// Writes a 16-bit unsigned integer to the `BytesWriter` in big-endian byte order.
    #[inline]
    pub fn write_u16_be(&mut self, n: u16) {
        self.write_slice(&n.to_be_bytes());
    }

    /// Writes a 16-bit signed integer to the `BytesWriter` in little-endian byte order.
    #[inline]
    pub fn write_i16_le(&mut self, n: i16) {
        self.write_slice(&n.to_le_bytes());
    }

    /// Writes a 16-bit signed integer to the `BytesWriter` in big-endian byte order.
    #[inline]
    pub fn write_i16_be(&mut self, n: i16) {
        self.write_slice(&n.to_be_bytes());
    }

    /// Writes a 32-bit unsigned integer to the `BytesWriter` in little-endian byte order.
    #[inline]
    pub fn write_u32_le(&mut self, n: u32) {
        self.write_slice(&n.to_le_bytes());
    }

    /// Writes a 32-bit unsigned integer to the `BytesWriter` in big-endian byte order.
    #[inline]
    pub fn write_u32_be(&mut self, n: u32) {
        self.write_slice(&n.to_be_bytes());
    }

    /// Writes a 32-bit signed integer to the `BytesWriter` in little-endian byte order.
    #[inline]
    pub fn write_i32_le(&mut self, n: i32) {
        self.write_slice(&n.to_le_bytes());
    }

    /// Writes a 32-bit signed integer to the `BytesWriter` in big-endian byte order.
    #[inline]
    pub fn write_i32_be(&mut self, n: i32) {
        self.write_slice(&n.to_be_bytes());
    }

    /// Writes a 64-bit unsigned integer to the `BytesWriter` in little-endian byte order.
    #[inline]
    pub fn write_u64_le(&mut self, n: u64) {
        self.write_slice(&n.to_le_bytes());
    }

    /// Writes a 64-bit unsigned integer to the `BytesWriter` in big-endian byte order.
    #[inline]
    pub fn write_u64_be(&mut self, n: u64) {
        self.write_slice(&n.to_be_bytes());
    }

    /// Writes a 64-bit signed integer to the `BytesWriter` in little-endian byte order.
    #[inline]
    pub fn write_i64_le(&mut self, n: i64) {
        self.write_slice(&n.to_le_bytes());
    }

    /// Writes a 64-bit signed integer to the `BytesWriter` in big-endian byte order.
    #[inline]
    pub fn write_i64_be(&mut self, n: i64) {
        self.write_slice(&n.to_be_bytes());
    }

    /// Writes a 32-bit floating-point number to the `BytesWriter` in little-endian byte order.
    #[inline]
    pub fn write_f32_le(&mut self, n: f32) {
        self.write_slice(&n.to_le_bytes());
    }

    /// Writes a 32-bit floating-point number to the `BytesWriter` in big-endian byte order.
    #[inline]
    pub fn write_f32_be(&mut self, n: f32) {
        self.write_slice(&n.to_be_bytes());
    }

    /// Writes a 64-bit floating-point number to the `BytesWriter` in little-endian byte order.
    #[inline]
    pub fn write_f64_le(&mut self, n: f64) {
        self.write_slice(&n.to_le_bytes());
    }

    /// Writes a 64-bit floating-point number to the `BytesWriter` in big-endian byte order.
    #[inline]
    pub fn write_f64_be(&mut self, n: f64) {
        self.write_slice(&n.to_be_bytes());
    }
}

impl io::Write for BytesWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.bytes.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.bytes.flush()
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.bytes.write_all(buf)
    }
}

impl AsRef<[u8]> for BytesWriter {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl From<Vec<u8>> for BytesWriter {
    fn from(bytes: Vec<u8>) -> Self {
        Self { bytes }
    }
}

impl From<BytesWriter> for Vec<u8> {
    fn from(writer: BytesWriter) -> Self {
        writer.into_bytes()
    }
}
