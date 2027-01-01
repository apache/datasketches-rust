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

use std::cmp::Ordering;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;
use std::ops::Deref;

use crate::error::Error;

/// A non-NaN floating-point wrapper with a total order and canonical hashing.
///
/// Construction rejects NaN. Infinities sort numerically. `-0.0` and `+0.0` compare and hash
/// equally while retaining their signs.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, PartialOrd)]
pub struct NonNanFloat<T>(T);

impl<T> NonNanFloat<T> {
    /// Returns the wrapped floating-point value.
    #[inline(always)]
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> Deref for NonNanFloat<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T: fmt::Debug> fmt::Debug for NonNanFloat<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl<T: fmt::Display> fmt::Display for NonNanFloat<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

macro_rules! impl_non_nan_float {
    ($float:ty) => {
        impl NonNanFloat<$float> {
            /// Wraps a non-NaN floating-point value.
            ///
            /// # Errors
            ///
            /// Returns `InvalidArgument` if `value` is NaN.
            #[inline(always)]
            pub fn new(value: $float) -> Result<Self, Error> {
                if value.is_nan() {
                    return Err(Error::invalid_argument(
                        "floating-point item must not be NaN",
                    ));
                }
                Ok(Self(value))
            }
        }

        impl Eq for NonNanFloat<$float> {}

        impl Hash for NonNanFloat<$float> {
            #[inline(always)]
            fn hash<H: Hasher>(&self, state: &mut H) {
                (self.0 + 0.0).to_bits().hash(state);
            }
        }

        impl Ord for NonNanFloat<$float> {
            #[inline(always)]
            fn cmp(&self, other: &Self) -> Ordering {
                // Construction rules out NaN, so these comparisons cover every possible value.
                if self.0 < other.0 {
                    Ordering::Less
                } else if self.0 > other.0 {
                    Ordering::Greater
                } else {
                    Ordering::Equal
                }
            }
        }
    };
}

impl_non_nan_float!(f32);
impl_non_nan_float!(f64);
