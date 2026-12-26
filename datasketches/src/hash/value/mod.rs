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

//! Hashable value wrappers for sketches.
//!
//! Sketch update APIs accept any value that implements [`Hash`]. For most Rust values, passing the
//! value directly is sufficient. This module provides value wrappers for cases where the default
//! implementation does not match the required input encoding.
//!
//! ## Input encodings
//!
//! * [`canonical_float`] widens floating-point values to `f64`, normalizes signed zero to `+0.0`,
//!   and maps all NaNs to one bit pattern before hashing.
//! * [`sign_extend`] interprets integers as signed at their original width and sign-extends them to
//!   64 bits before hashing.
//! * [`natural_extend`] widens signed integers to `i64` and unsigned integers to `u64` before
//!   hashing.
//! * [`raw_bytes`] hashes byte slices as their contents and strings as UTF-8 bytes, without length
//!   prefixes or terminators.
//!
//! Each module provides constructors and examples.

use std::hash::Hash;
use std::hash::Hasher;

macro_rules! impl_value_wrapper {
    ($wrapper:ident) => {
        impl<T> $wrapper<T> {
            /// Wraps the given value.
            #[inline(always)]
            pub fn new(value: T) -> Self
            where
                Self: std::hash::Hash,
            {
                Self(value)
            }

            /// Returns the wrapped value.
            #[inline(always)]
            pub fn into_inner(self) -> T {
                self.0
            }
        }

        impl<T> std::ops::Deref for $wrapper<T> {
            type Target = T;

            fn deref(&self) -> &T {
                &self.0
            }
        }

        impl<T> std::ops::DerefMut for $wrapper<T> {
            fn deref_mut(&mut self) -> &mut T {
                &mut self.0
            }
        }

        impl<T: std::fmt::Display> std::fmt::Display for $wrapper<T> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.0.fmt(f)
            }
        }
    };
}

pub mod canonical_float;
pub mod natural_extend;
pub mod raw_bytes;
pub mod sign_extend;

pub use self::canonical_float::CanonicalFloat;
pub use self::natural_extend::NaturalExtend;
pub use self::raw_bytes::RawBytes;
pub use self::sign_extend::SignExtend;

#[doc(hidden)] // for doctest
pub fn calculate_hash<T: Hash>(t: T) -> u64 {
    use std::hash::DefaultHasher;

    let mut s = DefaultHasher::new();
    t.hash(&mut s);
    s.finish()
}
