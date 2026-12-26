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

mod aod;
mod aos;
mod bloom;
mod countmin;
mod cpc;
mod ddsketch;
mod density;
mod frequencies;
mod hll;
mod kll;
mod quantiles;
mod req;
mod tdigest;
mod theta;
mod tuple;
mod uddsketch;
mod xor;

use std::fs;
use std::path::PathBuf;

use datasketches::error::Error;
use datasketches::error::ErrorKind;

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

fn generated_bytes(language: &str, stem: &str) -> Vec<u8> {
    let path = serialization_test_data(
        &format!("{language}_generated_files"),
        &format!("{stem}_{language}.sk"),
    );
    fs::read(&path).unwrap_or_else(|err| panic!("{}: {err}", path.display()))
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
