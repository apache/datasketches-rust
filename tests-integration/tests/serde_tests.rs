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
use std::path::PathBuf;

use datasketches::codec::BytesReader;
use datasketches::codec::BytesWriter;
use datasketches::codec::Value;
use datasketches::error::Error;
use datasketches::error::ErrorKind;

// Quantile fixtures order decimal strings numerically and may include leading spaces.
// Keep the original bytes for byte-for-byte round trips.
#[derive(Debug, Clone)]
struct NumericString(String);

impl NumericString {
    fn number(&self) -> u64 {
        self.0.trim_start().parse().unwrap()
    }
}

impl Ord for NumericString {
    fn cmp(&self, other: &Self) -> Ordering {
        self.number().cmp(&other.number())
    }
}

impl PartialEq for NumericString {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for NumericString {}

impl PartialOrd for NumericString {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Value for NumericString {
    fn encode(&self, writer: &mut BytesWriter) {
        self.0.encode(writer);
    }

    fn decode(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        String::decode(reader).map(Self)
    }
}

pub fn assert_deserialize_frames<T, U>(
    first: &[u8],
    second: &[u8],
    decode_first: impl for<'a> Fn(&'a [u8]) -> Result<(T, &'a [u8]), Error>,
    decode_second: impl for<'a> Fn(&'a [u8]) -> Result<(U, &'a [u8]), Error>,
) -> (T, U) {
    let buf = [first, second].concat();
    let (decoded_first, rest) = decode_first(&buf).unwrap();
    assert_eq!(rest, second);
    let (decoded_second, rest) = decode_second(rest).unwrap();
    assert!(rest.is_empty());

    let error = decode_second(&second[..second.len() - 1])
        .err()
        .expect("truncated frame decoded");
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    (decoded_first, decoded_second)
}

pub fn decode_hex(input: &str) -> Vec<u8> {
    assert_eq!(input.len() % 2, 0);
    input
        .as_bytes()
        .chunks_exact(2)
        .map(|digits| {
            let digits = std::str::from_utf8(digits).unwrap();
            u8::from_str_radix(digits, 16).unwrap()
        })
        .collect()
}

pub fn serialization_test_data(sub_dir: &str, name: &str) -> PathBuf {
    const SERDE_TESTS_DIR: &str = "tests/serde_tests";

    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join(SERDE_TESTS_DIR)
        .join(sub_dir)
        .join(name);

    if !path.exists() {
        panic!(
            r#"serialization test data file not found: {}

            Please ensure test data files are present in the repository. Generally, you can
            run the following commands from the project root to prepare the test data files
            if they are missing:

            $ cargo x prepare-testdata
        "#,
            path.display(),
        );
    }

    path
}

#[path = "serde_tests/aod.rs"]
mod aod;

#[path = "serde_tests/aos.rs"]
mod aos;

#[path = "serde_tests/bloom.rs"]
mod bloom;

#[path = "serde_tests/countmin.rs"]
mod countmin;

#[path = "serde_tests/cpc.rs"]
mod cpc;

#[path = "serde_tests/ddsketch.rs"]
mod ddsketch;

#[path = "serde_tests/density.rs"]
mod density;

#[path = "serde_tests/frequencies.rs"]
mod frequencies;

#[path = "serde_tests/hll.rs"]
mod hll;

#[path = "serde_tests/kll.rs"]
mod kll;

#[path = "serde_tests/quantiles.rs"]
mod quantiles;

#[path = "serde_tests/req.rs"]
mod req;

#[path = "serde_tests/tdigest.rs"]
mod tdigest;

#[path = "serde_tests/theta.rs"]
mod theta;

#[path = "serde_tests/tuple.rs"]
mod tuple;

#[path = "serde_tests/uddsketch.rs"]
mod uddsketch;

#[path = "serde_tests/xor.rs"]
mod xor;
