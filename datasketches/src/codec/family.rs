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

/// Defines the various families of sketch and set operation classes.
///
/// A family defines a set of classes that share fundamental algorithms and behaviors. The classes
/// within a family may still differ by how they are stored and accessed.
pub struct Family {
    /// The byte ID for this family.
    pub id: u8,
    /// The name for this family.
    pub name: &'static str,
}

impl Family {
    /// Theta Sketch for cardinality estimation.
    #[cfg(feature = "theta")]
    pub const THETA: Family = Family {
        id: 3,
        name: "THETA",
    };

    /// The HLL family of sketches.
    #[cfg(feature = "hll")]
    pub const HLL: Family = Family { id: 7, name: "HLL" };

    /// Classic Quantiles.
    #[cfg(feature = "quantiles")]
    pub const QUANTILES: Family = Family {
        id: 8,
        name: "QUANTILES",
    };

    /// Tuple Sketch for cardinality estimation with per-key summaries.
    #[cfg(any(feature = "aod", feature = "tuple"))]
    pub const TUPLE: Family = Family {
        id: 9,
        name: "TUPLE",
    };

    /// The Frequency family of sketches.
    #[cfg(feature = "frequencies")]
    pub const FREQUENCY: Family = Family {
        id: 10,
        name: "FREQUENCY",
    };

    /// Variance-optimal weighted sampling sketch.
    #[cfg(feature = "varopt")]
    pub const VAROPT: Family = Family {
        id: 13,
        name: "VAROPT",
    };

    /// Union of variance-optimal weighted sampling sketches.
    #[cfg(feature = "varopt")]
    pub const VAROPT_UNION: Family = Family {
        id: 14,
        name: "VAROPT_UNION",
    };

    /// KLL sketch for estimating quantiles and ranks.
    #[cfg(feature = "kll")]
    pub const KLL: Family = Family {
        id: 15,
        name: "KLL",
    };

    /// Compressed Probabilistic Counting (CPC) Sketch.
    #[cfg(feature = "cpc")]
    pub const CPC: Family = Family {
        id: 16,
        name: "CPC",
    };

    /// Relative Error Quantiles (REQ) sketch.
    #[cfg(feature = "req")]
    pub const REQ: Family = Family {
        id: 17,
        name: "REQ",
    };

    /// CountMin Sketch
    #[cfg(feature = "countmin")]
    pub const COUNTMIN: Family = Family {
        id: 18,
        name: "COUNTMIN",
    };

    /// T-Digest for estimating quantiles and ranks.
    #[cfg(feature = "tdigest")]
    pub const TDIGEST: Family = Family {
        id: 20,
        name: "TDIGEST",
    };

    /// Bloom Filter.
    #[cfg(feature = "bloom")]
    pub const BLOOMFILTER: Family = Family {
        id: 21,
        name: "BLOOMFILTER",
    };

    /// Immutable XOR Filter.
    #[cfg(feature = "xor")]
    pub const XORFILTER: Family = Family {
        id: 22,
        name: "XORFILTER",
    };

    /// Density sketch for streaming kernel density estimation.
    ///
    /// Uses family ID `23` instead of the legacy `datasketches-cpp` / `datasketches-python` ID
    /// `19`, which collided with EBPPS. The preamble length is encoded in 4-byte integers (`3`
    /// when empty, `6` when non-empty).
    #[cfg(feature = "density")]
    pub const DENSITY: Family = Family {
        id: 23,
        name: "DENSITY",
    };

    /// UDDSketch for reproducible quantile estimation with adaptive relative-value error
    /// guarantees.
    ///
    /// Family ID `24` and its native binary layout are experimental and may change in future
    /// releases while cross-language DataSketches standardization is underway.
    #[cfg(feature = "uddsketch")]
    pub const UDDSKETCH: Family = Family {
        id: 24,
        name: "UDDSKETCH",
    };

    /// DDSketch for estimating quantiles with relative-value error guarantees.
    ///
    /// Family ID `25` and its native binary layout are experimental and may change in future
    /// releases while cross-language DataSketches standardization is underway.
    #[cfg(feature = "ddsketch")]
    pub const DDSKETCH: Family = Family {
        id: 25,
        name: "DDSKETCH",
    };
}

impl Family {
    pub fn validate_id(&self, family_id: u8) -> Result<(), Error> {
        if family_id != self.id {
            Err(Error::invalid_family(self.id, family_id, self.name))
        } else {
            Ok(())
        }
    }
}
