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

//! Binary serialization of ArrayOfStrings sketches.
//!
//! ArrayOfStrings shares the compact Tuple binary format (`Family::TUPLE`, `sketch_type = 1`,
//! serial version `3`) used by [`CompactTupleSketch`](crate::tuple::CompactTupleSketch). The
//! ArrayOfStrings-specific summary serde lives in the [`Value`](crate::codec::Value)
//! implementation for [`ArrayOfStringsSummary`](crate::aos::ArrayOfStringsSummary): each summary
//! stores a little-endian `u32` total byte length (including itself), a `u8` node count, and one
//! little-endian `u32` byte length followed by the UTF-8 bytes per string. See datasketches-java,
//! datasketches-cpp, and datasketches-go for the on-disk format.
//!
//! This module intentionally defines no types of its own: serialization and deserialization go
//! through the generic Tuple machinery so that ArrayOfStrings and Tuple sketches with the same
//! summary encoding are interchangeable on the wire.
