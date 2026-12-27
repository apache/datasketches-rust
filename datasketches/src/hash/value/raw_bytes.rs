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

use std::cmp::Ordering;
use std::hash::Hash;
use std::hash::Hasher;

/// A byte or string value wrapper that hashes raw bytes.
///
/// See the [module level documentation](super) for more.
///
/// # Examples
///
/// ```
/// use datasketches::hash::value::calculate_hash;
/// use datasketches::hash::value::raw_bytes::RawBytes;
///
/// let hash = calculate_hash(RawBytes::new("abc"));
/// assert_eq!(calculate_hash(RawBytes::new(b"abc")), hash);
/// assert_eq!(calculate_hash(RawBytes::new([b'a', b'b', b'c'])), hash);
/// assert_eq!(calculate_hash(RawBytes::new(&String::from("abc"))), hash);
/// ```
#[repr(transparent)]
#[derive(Debug, Clone, Copy)]
pub struct RawBytes<T>(T);

impl_value_wrapper!(RawBytes);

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

impl<T: AsRef<[u8]>> PartialEq for RawBytes<T> {
    #[inline(always)]
    fn eq(&self, other: &Self) -> bool {
        self.0.as_ref() == other.0.as_ref()
    }
}

impl<T: AsRef<[u8]>> Eq for RawBytes<T> {}

impl<T: AsRef<[u8]>> PartialOrd for RawBytes<T> {
    #[inline(always)]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T: AsRef<[u8]>> Ord for RawBytes<T> {
    #[inline(always)]
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.as_ref().cmp(other.0.as_ref())
    }
}

impl<T: AsRef<[u8]>> Hash for RawBytes<T> {
    #[inline(always)]
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write(self.0.as_ref());
    }
}
