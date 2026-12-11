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

//! Sketch deserialization traits and built-in deserializers.

#[allow(dead_code)]
mod decode;
pub(crate) mod deserializer;
#[allow(dead_code)]
mod encode;
pub(crate) use self::decode::SketchSlice;
pub use self::deserializer::Deserializer;
pub use self::deserializer::FrameDeserializer;
pub use self::deserializer::SeededDeserializer;
#[allow(unused_imports)]
pub(crate) use self::encode::SketchBytes;

#[cfg(any(
    feature = "aod",
    feature = "bloom",
    feature = "countmin",
    feature = "cpc",
    feature = "ddsketch",
    feature = "density",
    feature = "frequencies",
    feature = "hll",
    feature = "kll",
    feature = "quantiles",
    feature = "req",
    feature = "tdigest",
    feature = "theta",
    feature = "tuple",
    feature = "uddsketch",
    feature = "xor",
))]
#[allow(dead_code)] // some utilities are only used for certain sketches
pub(crate) mod assert;

#[cfg(any(
    feature = "aod",
    feature = "bloom",
    feature = "countmin",
    feature = "cpc",
    feature = "ddsketch",
    feature = "density",
    feature = "frequencies",
    feature = "hll",
    feature = "kll",
    feature = "quantiles",
    feature = "req",
    feature = "tdigest",
    feature = "theta",
    feature = "tuple",
    feature = "uddsketch",
    feature = "xor",
))]
pub(crate) mod family;

#[cfg(any(feature = "ddsketch", feature = "uddsketch"))]
#[allow(dead_code)] // shared varint helpers are selectively used across ddsketch and uddsketch
pub(crate) mod varint;
