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

use crate::codec::BytesReader;
use crate::codec::BytesWriter;
use crate::codec::assert::insufficient_data;
use crate::error::Error;

/// A fixed-width numeric value supported by the ArrayOfNumbers compact wire format.
///
/// This trait is sealed and currently implemented only for `f32` and `f64`.
pub trait ArrayOfNumbersValue: private::ArrayOfNumbersValue {}

mod private {
    use std::fmt;

    use crate::codec::BytesReader;
    use crate::codec::BytesWriter;
    use crate::error::Error;

    pub trait ArrayOfNumbersValue: Copy + Send + Sync + fmt::Debug + PartialEq + 'static {
        const ZERO: Self;

        fn add_assign_value(&mut self, value: Self);
        fn write_le(self, bytes: &mut BytesWriter);
        fn read_le(cursor: &mut BytesReader<'_>) -> Result<Self, Error>;
    }
}

macro_rules! impl_array_of_numbers_value {
    ($ty:ty, $write_fn:ident, $read_fn:ident) => {
        impl private::ArrayOfNumbersValue for $ty {
            const ZERO: Self = 0.0;

            fn add_assign_value(&mut self, value: Self) {
                *self += value;
            }

            fn write_le(self, bytes: &mut BytesWriter) {
                bytes.$write_fn(self);
            }

            fn read_le(cursor: &mut BytesReader<'_>) -> Result<Self, Error> {
                cursor.$read_fn().map_err(insufficient_data("entry_values"))
            }
        }

        impl ArrayOfNumbersValue for $ty {}
    };
}

impl_array_of_numbers_value!(f32, write_f32_le, read_f32_le);
impl_array_of_numbers_value!(f64, write_f64_le, read_f64_le);

/// Combines value arrays of type `T` for keys shared by two ArrayOfNumbers sketches during
/// intersection.
pub trait ArrayOfNumbersCombiner<T = f64> {
    /// Combines `incoming` into `existing` in place.
    ///
    /// Both slices have length equal to the intersection operator's configured `num_values`.
    fn combine(&self, existing: &mut [T], incoming: &[T]);
}

pub fn validate_num_values(num_values: u8) -> Result<(), Error> {
    if num_values == 0 {
        return Err(Error::invalid_argument(
            "num_values must be greater than 0, got 0",
        ));
    }
    Ok(())
}

pub fn check_num_values(expected: u8, actual: usize, operation: &str) -> Result<(), Error> {
    if actual != usize::from(expected) {
        return Err(Error::invalid_argument(format!(
            "num_values mismatch for {operation}: expected {expected}, got {actual}"
        )));
    }
    Ok(())
}
