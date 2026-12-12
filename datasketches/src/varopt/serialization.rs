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

use super::item::VarOptItem;
use super::sketch::MAX_K;
use super::sketch::Sample;
use super::sketch::VarOptSketch;
use super::sketch::WeightSum;
use super::union::VarOptUnion;
use super::union::reservoir_weights;
use crate::codec::BytesReader;
use crate::codec::BytesWriter;
use crate::codec::assert::ensure_preamble_longs_in;
use crate::codec::assert::ensure_serial_version_is;
use crate::codec::assert::insufficient_data;
use crate::codec::family::Family;
use crate::common::ResizeFactor;
use crate::common::random::SplitMix64;
use crate::error::Error;

const SERIAL_VERSION: u8 = 2;
const EMPTY_FLAG: u8 = 4;
const GADGET_FLAG: u8 = 128;
const PREAMBLE_LONGS_EMPTY: u8 = 1;
const PREAMBLE_LONGS_WARMUP: u8 = 3;
const PREAMBLE_LONGS_SAMPLING: u8 = 4;
const PREAMBLE_LONGS_UNION_NONEMPTY: u8 = 4;
const PREAMBLE_LONGS_MASK: u8 = 0x3f;
const RESIZE_FACTOR_SHIFT: u8 = 6;
const MIN_POSITIVE_WEIGHT: f64 = f64::from_bits(1);

fn write_header(bytes: &mut BytesWriter, first_byte: u8, family: &Family, flags: u8, k: u32) {
    bytes.write_slice(&[first_byte, SERIAL_VERSION, family.id, flags]);
    bytes.write_u32_le(k);
}

fn read_header(cursor: &mut BytesReader<'_>, family: &Family) -> Result<(u8, u8, u32), Error> {
    let mut prefix = [0; 4];
    cursor
        .read_exact(&mut prefix)
        .map_err(insufficient_data("VarOpt header"))?;
    let [first_byte, serial_version, family_id, flags] = prefix;
    ensure_serial_version_is(SERIAL_VERSION, serial_version)?;
    family.validate_id(family_id)?;

    let k = cursor
        .read_u32_le()
        .map_err(insufficient_data("VarOpt capacity"))?;
    if !(1..=MAX_K).contains(&k) {
        return Err(Error::deserial(format!("invalid VarOpt capacity: {k}")));
    }
    Ok((first_byte, flags, k))
}

fn write_sketch<T: VarOptItem>(bytes: &mut BytesWriter, sketch: &VarOptSketch<T>, is_gadget: bool) {
    let is_empty = sketch.samples.is_empty();
    let num_reservoir = sketch.samples.len() - sketch.num_heavy;
    let family = &Family::VAROPT;
    let preamble_longs = if is_empty {
        PREAMBLE_LONGS_EMPTY
    } else if num_reservoir == 0 {
        PREAMBLE_LONGS_WARMUP
    } else {
        PREAMBLE_LONGS_SAMPLING
    };

    let first_byte = preamble_longs | (sketch.resize_factor.lg_value() << RESIZE_FACTOR_SHIFT);
    let mut flags = if is_empty { EMPTY_FLAG } else { 0 };
    if is_gadget {
        flags |= GADGET_FLAG;
    }
    write_header(bytes, first_byte, family, flags, sketch.k);
    if is_empty {
        return;
    }

    bytes.write_u64_le(sketch.num_inputs_seen);
    bytes.write_u32_le(sketch.num_heavy as u32);
    bytes.write_u32_le(num_reservoir as u32);
    if num_reservoir > 0 {
        bytes.write_f64_le(sketch.reservoir_weight);
    }

    let heavy = &sketch.samples[..sketch.num_heavy];
    for sample in heavy {
        bytes.write_f64_le(sample.weight);
    }

    if is_gadget {
        for chunk in heavy.chunks(8) {
            let mut marks = 0;
            for (bit, sample) in chunk.iter().enumerate() {
                marks |= u8::from(sample.marked) << bit;
            }
            bytes.write_u8(marks);
        }
    }

    for sample in &sketch.samples {
        sample.item.serialize_value(bytes);
    }
}

fn read_sketch<T: VarOptItem>(
    cursor: &mut BytesReader<'_>,
    expect_gadget: bool,
) -> Result<VarOptSketch<T>, Error> {
    let family = &Family::VAROPT;
    let (first_byte, flags, k) = read_header(cursor, family)?;
    let is_gadget = flags & GADGET_FLAG != 0;
    if is_gadget != expect_gadget || flags & !(EMPTY_FLAG | GADGET_FLAG) != 0 {
        return Err(Error::deserial(format!(
            "invalid VarOpt sketch flags: {flags}"
        )));
    }

    let preamble_longs = first_byte & PREAMBLE_LONGS_MASK;
    let resize_factor = match first_byte >> RESIZE_FACTOR_SHIFT {
        0 => ResizeFactor::X1,
        1 => ResizeFactor::X2,
        2 => ResizeFactor::X4,
        _ => ResizeFactor::X8,
    };

    if flags & EMPTY_FLAG != 0 {
        ensure_preamble_longs_in(&[PREAMBLE_LONGS_EMPTY], preamble_longs)?;
        let mut sketch = VarOptSketch::new(k)?;
        sketch.resize_factor = resize_factor;
        return Ok(sketch);
    }
    ensure_preamble_longs_in(
        &[PREAMBLE_LONGS_WARMUP, PREAMBLE_LONGS_SAMPLING],
        preamble_longs,
    )?;

    let num_inputs_seen = cursor
        .read_u64_le()
        .map_err(insufficient_data("VarOpt input count"))?;
    let num_heavy = cursor
        .read_u32_le()
        .map_err(insufficient_data("VarOpt heavy count"))?;
    let num_reservoir = cursor
        .read_u32_le()
        .map_err(insufficient_data("VarOpt reservoir count"))?;

    let num_retained = u64::from(num_heavy) + u64::from(num_reservoir);
    let reservoir_weight = if preamble_longs == PREAMBLE_LONGS_WARMUP {
        if num_heavy == 0 || num_reservoir != 0 || num_retained != num_inputs_seen || num_heavy > k
        {
            return Err(Error::deserial("inconsistent VarOpt warmup counts"));
        }
        0.0
    } else {
        if num_reservoir == 0 || num_retained != u64::from(k) || num_inputs_seen <= u64::from(k) {
            return Err(Error::deserial("inconsistent VarOpt sampling counts"));
        }

        let weight = cursor
            .read_f64_le()
            .map_err(insufficient_data("VarOpt reservoir weight"))?;
        if !weight.is_finite() || weight < MIN_POSITIVE_WEIGHT * f64::from(num_reservoir) {
            return Err(Error::deserial("invalid VarOpt reservoir weight"));
        }
        weight
    };

    let num_retained = num_retained as usize;
    let num_heavy = num_heavy as usize;
    if num_heavy > cursor.len() / size_of::<f64>() {
        return Err(Error::insufficient_data("VarOpt heavy weights"));
    }
    let heavy_weights = cursor.read_slice(num_heavy * size_of::<f64>())?;
    let marks = if is_gadget {
        let marks = cursor
            .read_slice(num_heavy.div_ceil(8))
            .map_err(insufficient_data("VarOpt gadget marks"))?;
        let used_bits = num_heavy % 8;
        if used_bits != 0 && marks[marks.len() - 1] >> used_bits != 0 {
            return Err(Error::deserial("invalid padding in VarOpt gadget marks"));
        }
        marks
    } else {
        &[]
    };
    if num_retained > cursor.len() {
        return Err(Error::insufficient_data("VarOpt items"));
    }

    let mut weights = BytesReader::new(heavy_weights);
    let mut samples = Vec::new();
    let tau = reservoir_weight / f64::from(num_reservoir.max(1));
    for index in 0..num_retained {
        let (weight, marked) = if index < num_heavy {
            let weight = weights
                .read_f64_le()
                .map_err(insufficient_data("VarOpt heavy weight"))?;
            if !weight.is_finite() || weight <= 0.0 {
                return Err(Error::deserial("invalid VarOpt heavy weight"));
            }
            // Allow for rounding differences in how peers compare weights with the threshold.
            if weight < tau && (tau - weight) / tau > 4.0 * f64::EPSILON {
                return Err(Error::deserial(
                    "VarOpt heavy weight is below the reservoir threshold",
                ));
            }
            let marked = is_gadget && marks[index / 8] & (1 << (index % 8)) != 0;
            (weight, marked)
        } else {
            (0.0, false)
        };

        let remaining = cursor.len();
        let item = T::deserialize_value(cursor)?;
        if cursor.len() >= remaining {
            return Err(Error::deserial("VarOpt item decoder did not consume bytes"));
        }
        samples.push(Sample {
            item,
            weight,
            marked,
        });
    }
    let sketch = VarOptSketch::from_parts(
        k,
        num_inputs_seen,
        samples,
        num_heavy,
        reservoir_weight,
        resize_factor,
        SplitMix64::from_thread_rng(),
    );
    if sketch.total_weight_overflows() {
        return Err(Error::deserial(
            "VarOpt total weight exceeds the finite range",
        ));
    }
    Ok(sketch)
}

impl<T: VarOptItem> VarOptSketch<T> {
    /// Serializes the sketch to a byte vector.
    ///
    /// # Panics
    ///
    /// Panics if a `String` item exceeds `u32::MAX` bytes.
    ///
    /// # Cross-language compatibility
    ///
    /// The serialized data can be read by other DataSketches implementations when the [item encoding](VarOptItem) matches.
    /// DataSketches Java and DataSketches Go require the input count to fit in an `i64`.
    /// DataSketches C++ 5.3.1 can read a sketch in sampling mode but may fail on the next update.
    pub fn serialize(&self) -> Vec<u8> {
        let mut bytes = BytesWriter::new();
        write_sketch(&mut bytes, self, false);
        bytes.into_bytes()
    }

    /// Deserializes a version `2` VarOpt sketch from `bytes`.
    ///
    /// The input slice must contain exactly one serialized sketch.
    /// Use [`Self::deserialize_frame`] to read the first sketch from a sequence of frames.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the input is truncated or malformed, violates the sketch's invariants, or contains trailing bytes.
    /// Errors from [`VarOptItem::deserialize_value`] are propagated.
    ///
    /// # Cross-language compatibility
    ///
    /// Also accepts data serialized by other DataSketches implementations when the [item encoding](VarOptItem) matches and the capacity is in `1..=2_147_483_646`.
    /// The exact sum of the heavy weights and reservoir weight must round to a finite `f64`.
    /// A heavy item's weight can fall below the reservoir threshold in some union results.
    /// This can occur with data from DataSketches C++ and DataSketches Java.
    /// This method returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the shortfall relative to the threshold exceeds `4 * f64::EPSILON`.
    pub fn deserialize(bytes: &[u8]) -> Result<Self, Error> {
        BytesReader::decode_complete(bytes, "VarOpt", |cursor| read_sketch(cursor, false))
    }

    /// Deserializes the first sketch in `bytes` and returns it with the remaining bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the first frame is truncated or malformed or violates the sketch's invariants.
    /// Errors from [`VarOptItem::deserialize_value`] are propagated.
    pub fn deserialize_frame(bytes: &[u8]) -> Result<(Self, &[u8]), Error> {
        BytesReader::decode_frame(bytes, |cursor| read_sketch(cursor, false))
    }
}

impl<T: VarOptItem> VarOptUnion<T> {
    /// Serializes the union to a byte vector.
    ///
    /// # Panics
    ///
    /// Panics if a `String` item exceeds `u32::MAX` bytes.
    ///
    /// # Cross-language compatibility
    ///
    /// The serialized data can be read by other DataSketches implementations when the [item encoding](VarOptItem) matches.
    /// DataSketches Java and DataSketches Go require the input count to fit in an `i64`.
    /// DataSketches C++ 5.3.1 sums the marked weights in serialized order.
    /// If this sum overflows while filling the result reservoir, result extraction fails.
    pub fn serialize(&self) -> Vec<u8> {
        let mut bytes = BytesWriter::new();
        let family = &Family::VAROPT_UNION;
        let k = self.gadget.k;
        if self.num_inputs_seen == 0 {
            write_header(&mut bytes, PREAMBLE_LONGS_EMPTY, family, EMPTY_FLAG, k);
        } else {
            write_header(&mut bytes, PREAMBLE_LONGS_UNION_NONEMPTY, family, 0, k);
            bytes.write_u64_le(self.num_inputs_seen);
            // C++ and Java check the numerator if all marks in an exact gadget share a threshold.
            // Write the same sum they compute by adding the marked weights in wire order.
            // The compensated sum can differ from it by more than their absolute tolerance.
            let numerator = if !self.gadget.is_estimation_mode()
                && self.gadget.num_marked_heavy as u64 == self.outer_tau_denominator
            {
                self.outer_tau_numerator.sequential_weight()
            } else {
                self.outer_tau_numerator.weight()
            };
            bytes.write_f64_le(numerator);
            bytes.write_u64_le(self.outer_tau_denominator);
            write_sketch(&mut bytes, &self.gadget, true);
        }
        bytes.into_bytes()
    }

    /// Deserializes a version `2` VarOpt union from `bytes`.
    ///
    /// The input slice must contain exactly one serialized union.
    /// Use [`Self::deserialize_frame`] to read the first union from a sequence of frames.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the input is truncated or malformed, violates the union's invariants, or contains trailing bytes.
    /// Errors from [`VarOptItem::deserialize_value`] are propagated.
    ///
    /// # Cross-language compatibility
    ///
    /// Also accepts data serialized by other DataSketches implementations when the [item encoding](VarOptItem) matches and the capacity is in `1..=2_147_483_646`.
    /// The union's internal sketch stores heavy item weights and a total reservoir weight.
    /// Their exact sum must round to a finite `f64`.
    /// DataSketches C++ and DataSketches Java assign rounding error to the last reservoir item.
    /// This method may redistribute that weight among marked items that share a threshold.
    /// Serializing the restored union can therefore produce different bytes.
    pub fn deserialize(bytes: &[u8]) -> Result<Self, Error> {
        BytesReader::decode_complete(bytes, "VarOpt union", Self::decode)
    }

    /// Deserializes the first union in `bytes` and returns it with the remaining bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the first frame is truncated or malformed or violates the union's invariants.
    /// Errors from [`VarOptItem::deserialize_value`] are propagated.
    pub fn deserialize_frame(bytes: &[u8]) -> Result<(Self, &[u8]), Error> {
        BytesReader::decode_frame(bytes, Self::decode)
    }

    fn decode(cursor: &mut BytesReader<'_>) -> Result<Self, Error> {
        let family = &Family::VAROPT_UNION;
        let (preamble_longs, flags, k) = read_header(cursor, family)?;
        if flags & !EMPTY_FLAG != 0 {
            return Err(Error::deserial(format!(
                "invalid VarOpt union flags: {flags}"
            )));
        }
        if flags & EMPTY_FLAG != 0 {
            ensure_preamble_longs_in(&[PREAMBLE_LONGS_EMPTY], preamble_longs)?;
            return Self::new(k);
        }
        ensure_preamble_longs_in(&[PREAMBLE_LONGS_UNION_NONEMPTY], preamble_longs)?;

        let num_inputs_seen = cursor
            .read_u64_le()
            .map_err(insufficient_data("VarOpt union input count"))?;
        let outer_tau_numerator = cursor
            .read_f64_le()
            .map_err(insufficient_data("VarOpt union outer tau numerator"))?;
        let outer_tau_denominator = cursor
            .read_u64_le()
            .map_err(insufficient_data("VarOpt union outer tau denominator"))?;
        let mut gadget = read_sketch(cursor, true)?;

        if gadget.k != k || gadget.num_inputs_seen == 0 || num_inputs_seen < gadget.num_inputs_seen
        {
            return Err(Error::deserial(
                "inconsistent VarOpt union and gadget counts",
            ));
        }
        let outer_tau_numerator = if outer_tau_denominator == 0 {
            if outer_tau_numerator != 0.0
                || gadget.num_marked_heavy != 0
                || num_inputs_seen != gadget.num_inputs_seen
            {
                return Err(Error::deserial("inconsistent VarOpt union outer tau"));
            }
            WeightSum::default()
        } else {
            if !outer_tau_numerator.is_finite()
                || outer_tau_numerator < MIN_POSITIVE_WEIGHT * outer_tau_denominator as f64
                || outer_tau_denominator > gadget.num_inputs_seen
                || num_inputs_seen == gadget.num_inputs_seen
            {
                return Err(Error::deserial("inconsistent VarOpt union outer tau"));
            }

            let exact_gadget = !gadget.is_estimation_mode();
            let num_marks = gadget.num_marked_heavy as u64;
            if exact_gadget && num_marks < outer_tau_denominator {
                return Err(Error::deserial(
                    "VarOpt union outer tau count exceeds gadget marks",
                ));
            }
            let marked_weights = || {
                gadget
                    .samples
                    .iter()
                    .filter(|sample| sample.marked)
                    .map(|sample| sample.weight)
            };
            let mut marked_weight = WeightSum::default();
            let represented_weight = if exact_gadget {
                for weight in marked_weights() {
                    marked_weight.add(weight);
                }
                marked_weight.weight()
            } else {
                gadget.total_weight()
            };
            // Only inputs with the highest reservoir threshold contribute to the numerator.
            // An exact gadget retains every mark.
            // If the counts match, the numerator and the marked weights cover the same items.
            // The sums can still differ because the order of addition affects rounding.
            let difference = outer_tau_numerator - represented_weight;
            let common_threshold = exact_gadget && num_marks == outer_tau_denominator;
            let difference = if common_threshold {
                difference.abs()
            } else {
                difference
            };
            let relative_error = difference / outer_tau_numerator.max(represented_weight);
            let tolerance = 4.0 * f64::EPSILON * gadget.num_inputs_seen as f64;
            if relative_error > tolerance {
                return Err(Error::deserial(
                    "inconsistent VarOpt union outer tau weight",
                ));
            }
            if common_threshold {
                // C++ and Java assign each input's rounding error to its last marked item.
                // Below twice the smallest positive normal value, addition is exact.
                // Division can lose at most half a subnormal unit per mark.
                // For larger totals, allow for rounding in the sum as well.
                let tau = marked_weight.mean(num_marks as f64);
                let mut allowed_deviation = MIN_POSITIVE_WEIGHT * (num_marks / 2) as f64;
                if represented_weight >= 2.0 * f64::MIN_POSITIVE {
                    allowed_deviation += 4.0 * f64::EPSILON * num_marks as f64 * represented_weight;
                }
                let mut deviation = 0.0;
                let mut adjacent = true;
                for weight in marked_weights() {
                    deviation += (weight - tau).abs();
                    adjacent &= (tau.next_down()..=tau.next_up()).contains(&weight);
                }
                if deviation > allowed_deviation {
                    return Err(Error::deserial("inconsistent VarOpt union marked weight"));
                }
                // C++ and Java sum the first 30 weights in order to split 96 across 31 marks.
                // The last mark gets 96 minus that sum.
                // Compensated summation of all 31 weights then gives 96.00000000000004.
                // A later merge at 96/31 can miss the tie and drop a sample.
                // Split the sum across adjacent floats once to keep tau stable on merge or read.
                if !adjacent {
                    let mut next_weight = reservoir_weights(
                        outer_tau_numerator,
                        gadget.num_marked_heavy,
                        outer_tau_numerator / num_marks as f64,
                    );
                    marked_weight = WeightSum::default();
                    let marked = gadget.samples.iter_mut().filter(|sample| sample.marked);
                    for sample in marked {
                        sample.weight = next_weight(&mut gadget.rng);
                        marked_weight.add(sample.weight);
                    }
                    gadget.refresh_weight_upper_bound();
                    if gadget.total_weight_overflows() {
                        return Err(Error::deserial(
                            "VarOpt total weight exceeds the finite range",
                        ));
                    }
                }
                marked_weight
            } else {
                WeightSum::new(outer_tau_numerator)
            }
        };

        Ok(Self {
            gadget,
            num_inputs_seen,
            outer_tau_numerator,
            outer_tau_denominator,
        })
    }
}
