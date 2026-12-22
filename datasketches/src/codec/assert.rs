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

use crate::error::Error;

pub fn insufficient_data(tag: &'static str) -> impl FnOnce(Error) -> Error {
    move |error| Error::insufficient_data_of(tag, error.message())
}

pub fn ensure_serial_version_is(expected: u8, actual: u8) -> Result<(), Error> {
    if expected == actual {
        Ok(())
    } else {
        Err(Error::deserial(format!(
            "unsupported serial version: expected {expected}, got {actual}"
        )))
    }
}

pub fn ensure_preamble_longs_in(expected: &[u8], actual: u8) -> Result<(), Error> {
    if expected.contains(&actual) {
        Ok(())
    } else {
        Err(Error::invalid_preamble_longs(expected, actual))
    }
}

pub fn ensure_preamble_ints_is(expected: u8, actual: u8) -> Result<(), Error> {
    if expected == actual {
        Ok(())
    } else {
        Err(Error::invalid_preamble_ints(expected, actual))
    }
}

#[inline]
pub fn ensure_payload_size(
    available: usize,
    count: usize,
    min_item_bytes: usize,
) -> Result<(), Error> {
    let required = count
        .checked_mul(min_item_bytes)
        .ok_or_else(|| Error::deserial("item payload length overflows usize"))?;
    if available < required {
        return Err(Error::insufficient_data(format_args!(
            "expected at least {required} bytes for {count} values, got {available}"
        )));
    }
    Ok(())
}
