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

//! Raw byte and string hash value wrappers.
//!
//! [`RawBytes`] hashes byte slices as their contents and strings as UTF-8 bytes, without length
//! prefixes or terminators.

use std::hash::Hash;
use std::hash::Hasher;

use crate::hash::value::Value;

/// A byte or string value wrapper that hashes raw bytes.
///
/// See the [module level documentation](super) for more.
pub type RawBytes<T> = Value<T, RawBytesStrategy>;

/// Hashing strategy for [`RawBytes`].
#[doc(hidden)]
pub struct RawBytesStrategy;

/// Creates a raw-byte hashable value from a byte vector.
///
/// This hashes the vector contents without Rust's slice length prefix.
///
/// # Examples
///
/// ```
/// use datasketches::hash::value::calculate_hash;
/// use datasketches::hash::value::raw_bytes::from_slice;
/// use datasketches::hash::value::raw_bytes::from_vec;
///
/// assert_eq!(
///     calculate_hash(from_vec(b"abc".to_vec())),
///     calculate_hash(from_slice(b"abc"))
/// );
/// assert!(from_vec(vec![]).is_empty());
/// assert!(!from_vec(b"abc".to_vec()).is_empty());
/// ```
pub fn from_vec(v: Vec<u8>) -> RawBytes<Vec<u8>> {
    RawBytes::new(v)
}

/// Creates a raw-byte hashable value from a string.
///
/// This hashes the UTF-8 bytes of the string without a length prefix or terminator.
///
/// # Examples
///
/// ```
/// use datasketches::hash::value::calculate_hash;
/// use datasketches::hash::value::raw_bytes::from_str;
/// use datasketches::hash::value::raw_bytes::from_string;
///
/// assert_eq!(
///     calculate_hash(from_string("abc".to_owned())),
///     calculate_hash(from_str("abc"))
/// );
/// assert!(from_string(String::new()).is_empty());
/// assert!(!from_string("abc".to_string()).is_empty());
/// ```
pub fn from_string(v: String) -> RawBytes<String> {
    RawBytes::new(v)
}

/// Creates a raw-byte hashable value from a byte slice.
///
/// This hashes the slice contents without Rust's slice length prefix.
///
/// # Examples
///
/// ```
/// use datasketches::hash::value::calculate_hash;
/// use datasketches::hash::value::raw_bytes::from_slice;
/// use datasketches::hash::value::raw_bytes::from_vec;
///
/// assert_eq!(
///     calculate_hash(from_slice(b"abc")),
///     calculate_hash(from_vec(b"abc".to_vec()))
/// );
/// assert!(from_slice(&[]).is_empty());
/// assert!(!from_slice(b"abc").is_empty());
/// ```
pub fn from_slice(v: &[u8]) -> RawBytes<&[u8]> {
    RawBytes::new(v)
}

/// Creates a raw-byte hashable value from a string slice.
///
/// This hashes the UTF-8 bytes of the string slice without a length prefix or terminator.
///
/// # Examples
///
/// ```
/// use datasketches::hash::value::calculate_hash;
/// use datasketches::hash::value::raw_bytes::from_str;
/// use datasketches::hash::value::raw_bytes::from_string;
///
/// assert_eq!(
///     calculate_hash(from_str("abc")),
///     calculate_hash(from_string("abc".to_owned()))
/// );
/// assert!(from_str("").is_empty());
/// assert!(!from_str("abc").is_empty());
/// ```
pub fn from_str(v: &str) -> RawBytes<&str> {
    RawBytes::new(v)
}

macro_rules! impl_raw_bytes {
    ($t:ty) => {
        impl Hash for RawBytes<$t> {
            #[inline(always)]
            fn hash<H: Hasher>(&self, state: &mut H) {
                state.write(self.value.as_ref());
            }
        }
    };
}

impl_raw_bytes!(Vec<u8>);
impl_raw_bytes!(&[u8]);
impl_raw_bytes!(String);
impl_raw_bytes!(&str);
