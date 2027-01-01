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

//! Canonical floating-point hash value wrappers.
//!
//! [`CanonicalFloat`] maps `f32` and `f64` values through a canonical `f64` bit pattern before
//! hashing. Signed zero values hash the same, all NaN values use one canonical NaN bit pattern, and
//! equal `f32`/`f64` values hash the same.

use std::hash::Hash;
use std::hash::Hasher;

/// A floating-point value wrapper that uses canonical floating-point hashing.
///
/// Equality compares the same canonical `f64` bit patterns used by [`Hash`]. Wrapped `-0.0` and
/// `+0.0` compare equal, and all wrapped `NaN` values of the same type compare equal.
#[repr(transparent)]
#[derive(Debug, Clone, Copy)]
pub struct CanonicalFloat<T>(T);

impl_value_wrapper!(CanonicalFloat);

/// Creates a canonical hashable value from an `f32` value.
///
/// `f32` values are converted to `f64` before hashing. Values that are not exactly representable in
/// `f32` may hash differently from the corresponding `f64` value. Signed zero values hash the same,
/// and all NaN values use one canonical NaN bit pattern.
///
/// # Examples
///
/// ```
/// use datasketches::hash::value::calculate_hash;
/// use datasketches::hash::value::canonical_float;
///
/// assert_eq!(
///     canonical_float::from_f32(-0.0),
///     canonical_float::from_f32(0.0)
/// );
/// assert_eq!(
///     canonical_float::from_f32(f32::NAN),
///     canonical_float::from_f32(-f32::NAN)
/// );
/// assert_eq!(
///     calculate_hash(canonical_float::from_f32(0.0)),
///     calculate_hash(canonical_float::from_f32(-0.0))
/// );
/// assert_eq!(
///     calculate_hash(canonical_float::from_f32(5.0)),
///     calculate_hash(canonical_float::from_f64(5.0))
/// );
/// assert_ne!(
///     calculate_hash(canonical_float::from_f32(3.15)),
///     calculate_hash(canonical_float::from_f64(3.15))
/// );
/// ```
#[inline(always)]
pub fn from_f32(v: f32) -> CanonicalFloat<f32> {
    CanonicalFloat::new(v)
}

/// Creates a canonical hashable value from an `f64` value.
///
/// Signed zero values hash the same, and all NaN values use one canonical NaN bit pattern.
///
/// # Examples
///
/// ```
/// use datasketches::hash::value::calculate_hash;
/// use datasketches::hash::value::canonical_float;
///
/// assert_eq!(
///     canonical_float::from_f64(-0.0),
///     canonical_float::from_f64(0.0)
/// );
/// assert_eq!(
///     canonical_float::from_f64(f64::NAN),
///     canonical_float::from_f64(-f64::NAN)
/// );
/// assert_eq!(
///     calculate_hash(canonical_float::from_f64(0.0)),
///     calculate_hash(canonical_float::from_f64(-0.0))
/// );
/// assert_eq!(
///     calculate_hash(canonical_float::from_f32(5.0)),
///     calculate_hash(canonical_float::from_f64(5.0))
/// );
/// assert_ne!(
///     calculate_hash(canonical_float::from_f32(3.15)),
///     calculate_hash(canonical_float::from_f64(3.15))
/// );
/// ```
#[inline(always)]
pub fn from_f64(v: f64) -> CanonicalFloat<f64> {
    CanonicalFloat::new(v)
}

#[inline(always)]
fn canonical_bits(value: f64) -> u64 {
    if value.is_nan() {
        // Canonical NaN used by datasketches-java via Double.doubleToLongBits().
        0x7ff8000000000000u64
    } else {
        // Adding positive zero maps -0.0 to +0.0 under roundTiesToEven.
        (value + 0.0).to_bits()
    }
}

impl PartialEq for CanonicalFloat<f32> {
    #[inline(always)]
    fn eq(&self, other: &Self) -> bool {
        canonical_bits(f64::from(self.0)) == canonical_bits(f64::from(other.0))
    }
}

impl Eq for CanonicalFloat<f32> {}

impl Hash for CanonicalFloat<f32> {
    #[inline(always)]
    fn hash<H: Hasher>(&self, state: &mut H) {
        canonical_bits(f64::from(self.0)).hash(state);
    }
}

impl PartialEq for CanonicalFloat<f64> {
    #[inline(always)]
    fn eq(&self, other: &Self) -> bool {
        canonical_bits(self.0) == canonical_bits(other.0)
    }
}

impl Eq for CanonicalFloat<f64> {}

impl Hash for CanonicalFloat<f64> {
    #[inline(always)]
    fn hash<H: Hasher>(&self, state: &mut H) {
        canonical_bits(self.0).hash(state);
    }
}
