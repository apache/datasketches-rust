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

use std::path::PathBuf;

use datasketches::codec::SketchSlice;
use datasketches::error::Error;
use datasketches::error::ErrorKind;

pub fn assert_deserialize_with_frames<T, U>(
    first: &[u8],
    second: &[u8],
    decode_first: impl Fn(&mut SketchSlice<'_>) -> Result<T, Error>,
    decode_second: impl Fn(&mut SketchSlice<'_>) -> Result<U, Error>,
) -> (T, U) {
    let buf = [first, second].concat();
    let mut cursor = SketchSlice::new(&buf);
    let decoded_first = decode_first(&mut cursor).unwrap();
    assert_eq!(cursor.position(), first.len());
    assert_eq!(cursor.remaining(), second);
    let decoded_second = decode_second(&mut cursor).unwrap();
    assert_eq!(cursor.position(), buf.len());
    assert!(cursor.is_empty());

    let mut cursor = SketchSlice::new(&buf[..buf.len() - 1]);
    cursor.advance(first.len());
    let error = decode_second(&mut cursor)
        .err()
        .expect("truncated frame decoded");
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(cursor.position(), first.len());
    assert_eq!(cursor.remaining(), &second[..second.len() - 1]);
    (decoded_first, decoded_second)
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
