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

use std::iter;

use crate::codec::BytesReader;
use crate::codec::BytesWriter;
use crate::codec::Deserializer;
use crate::codec::FrameDeserializer;
use crate::codec::assert::ensure_preamble_longs_in;
use crate::codec::assert::ensure_serial_version_is;
use crate::codec::assert::insufficient_data;
use crate::codec::family::Family;
use crate::error::Error;
use crate::quantiles::QuantilesFloat;
use crate::quantiles::QuantilesSketch;
use crate::quantiles::QuantilesValue;

const SERIAL_VERSION: u8 = 3;
const EMPTY_PREAMBLE_LONGS: u8 = 1;
const NONEMPTY_PREAMBLE_LONGS: u8 = 2;
const FLAG_READ_ONLY: u8 = 1 << 1;
const FLAG_EMPTY: u8 = 1 << 2;
const FLAG_COMPACT: u8 = 1 << 3;
const FLAG_ORDERED: u8 = 1 << 4;

struct Header {
    flags: u8,
    k: u16,
    is_empty: bool,
    compact: bool,
}

fn parse_header(input: &mut BytesReader<'_>) -> Result<Header, Error> {
    let preamble_longs = input
        .read_u8()
        .map_err(insufficient_data("preamble longs"))?;
    let version = input
        .read_u8()
        .map_err(insufficient_data("serial version"))?;
    let family = input.read_u8().map_err(insufficient_data("family"))?;
    let flags = input.read_u8().map_err(insufficient_data("flags"))?;
    let k = input.read_u16_le().map_err(insufficient_data("k"))?;
    input.read_u16_le().map_err(insufficient_data("unused"))?;

    ensure_serial_version_is(SERIAL_VERSION, version)?;
    Family::QUANTILES.validate_id(family)?;
    if flags & !(FLAG_READ_ONLY | FLAG_EMPTY | FLAG_COMPACT | FLAG_ORDERED) != 0 {
        return Err(Error::deserial(format!(
            "invalid Classic Quantiles flags: {flags:#x}"
        )));
    }
    let is_empty = flags & FLAG_EMPTY != 0;
    if is_empty {
        // Java direct compact can declare two longs for an eight-byte empty sketch.
        ensure_preamble_longs_in(
            &[EMPTY_PREAMBLE_LONGS, NONEMPTY_PREAMBLE_LONGS],
            preamble_longs,
        )?;
    } else {
        ensure_preamble_longs_in(&[NONEMPTY_PREAMBLE_LONGS], preamble_longs)?;
    }
    Ok(Header {
        flags,
        k,
        is_empty,
        compact: flags & FLAG_COMPACT != 0,
    })
}

fn read_total_weight(input: &mut BytesReader<'_>) -> Result<u64, Error> {
    let weight = input
        .read_u64_le()
        .map_err(insufficient_data("total weight"))?;
    if weight == 0 {
        return Err(Error::deserial(
            "a nonempty sketch must have positive total weight",
        ));
    }
    Ok(weight)
}

impl<T: QuantilesValue + Ord> QuantilesSketch<T> {
    /// Serializes this sketch into bytes in ordered compact version `3` format.
    ///
    /// # Panics
    ///
    /// Panics if a `String` item exceeds `u32::MAX` bytes.
    ///
    /// # Cross-language compatibility
    ///
    /// The serialized data can be read by other DataSketches implementations when the
    /// [item encoding and ordering](QuantilesValue) match.
    /// DataSketches Java requires the total weight to fit in an `i64`.
    pub fn serialize(&self) -> Vec<u8> {
        let (preamble_longs, flags) = if self.is_empty() {
            (
                EMPTY_PREAMBLE_LONGS,
                FLAG_COMPACT | FLAG_ORDERED | FLAG_EMPTY,
            )
        } else {
            (NONEMPTY_PREAMBLE_LONGS, FLAG_COMPACT | FLAG_ORDERED)
        };
        let item_bytes = self
            .min_item()
            .into_iter()
            .chain(self.max_item())
            .chain(self.levels.iter().flatten())
            .map(T::serialized_size)
            .sum::<usize>();
        let mut bytes = BytesWriter::with_capacity(usize::from(preamble_longs) * 8 + item_bytes);
        bytes.write_u8(preamble_longs);
        bytes.write_u8(SERIAL_VERSION);
        bytes.write_u8(Family::QUANTILES.id);
        bytes.write_u8(flags);
        bytes.write_u16_le(self.k());
        bytes.write_u16_le(0);

        if let Some((min, max)) = self.min_item().zip(self.max_item()) {
            bytes.write_u64_le(self.total_weight());
            min.serialize_value(&mut bytes);
            max.serialize_value(&mut bytes);

            let mut base: Vec<_> = self.levels[0].iter().collect();
            base.sort_unstable();
            for item in base.into_iter().chain(self.levels[1..].iter().flatten()) {
                item.serialize_value(&mut bytes);
            }
        }
        bytes.into_bytes()
    }

    /// Deserializes one complete compact version `3` Classic Quantiles image.
    ///
    /// Use [`Self::deserialize_frame`] for a concatenated or padded buffer. To read a noncompact
    /// image from DataSketches Java's `UpdateDoublesSketch.toByteArray()`, use
    /// [`Self::deserialize_with`] with [`QuantilesDeserializer::doubles()`].
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) for noncompact,
    /// truncated, or malformed images, invalid sketch contents, or trailing bytes.
    /// Errors from [`QuantilesValue::deserialize_value`] are propagated.
    ///
    /// # Cross-language compatibility
    ///
    /// Also accepts data serialized by other DataSketches implementations when the image is
    /// compact and the [item encoding and ordering](QuantilesValue) match.
    pub fn deserialize(bytes: &[u8]) -> Result<Self, Error> {
        BytesReader::decode_complete(bytes, "Classic Quantiles", Self::decode_compact)
    }

    /// Deserializes one complete sketch image with the supplied deserializer.
    ///
    /// # Deserializers
    ///
    /// - [`QuantilesDeserializer::doubles()`] reads a compact or noncompact version `3` doubles
    ///   image into a `QuantilesSketch<QuantilesFloat<f64>>` and rejects trailing bytes.
    ///
    /// # Errors
    ///
    /// Propagates errors from [`Deserializer::deserialize`].
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::quantiles::QuantilesDeserializer;
    /// use datasketches::quantiles::QuantilesFloat;
    /// use datasketches::quantiles::QuantilesSketch;
    ///
    /// let bytes = [1, 3, 8, 4, 128, 0, 0, 0]; // Empty noncompact doubles image.
    /// let sketch = QuantilesSketch::<QuantilesFloat<f64>>::deserialize_with(
    ///     &bytes,
    ///     QuantilesDeserializer::doubles(),
    /// )?;
    /// assert!(sketch.is_empty());
    /// # Ok::<(), datasketches::error::Error>(())
    /// ```
    pub fn deserialize_with<D: Deserializer<Self>>(
        bytes: &[u8],
        deserializer: D,
    ) -> Result<Self, Error> {
        deserializer.deserialize(bytes)
    }

    /// Deserializes a compact version `3` frame and returns the sketch and remaining bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) for a noncompact,
    /// truncated, or malformed frame or invalid sketch contents.
    /// Errors from [`QuantilesValue::deserialize_value`] are propagated.
    pub fn deserialize_frame(bytes: &[u8]) -> Result<(Self, &[u8]), Error> {
        BytesReader::decode_frame(bytes, Self::decode_compact)
    }

    /// Deserializes one frame with the supplied deserializer.
    ///
    /// # Deserializers
    ///
    /// - [`QuantilesDeserializer::doubles()`] reads one compact or noncompact version `3` doubles
    ///   frame and returns the `QuantilesSketch<QuantilesFloat<f64>>` and remaining bytes.
    ///
    /// # Errors
    ///
    /// Propagates errors from [`FrameDeserializer::deserialize_frame`].
    pub fn deserialize_frame_with<D: FrameDeserializer<Self>>(
        bytes: &[u8],
        deserializer: D,
    ) -> Result<(Self, &[u8]), Error> {
        deserializer.deserialize_frame(bytes)
    }

    fn decode_compact(input: &mut BytesReader<'_>) -> Result<Self, Error> {
        let header = parse_header(input)?;
        if !header.compact {
            return Err(Error::deserial(
                "noncompact Classic Quantiles images require QuantilesDeserializer::doubles()",
            ));
        }
        let sketch = Self::new(header.k).map_err(|error| Error::deserial(error.message()))?;
        if header.is_empty {
            return Ok(sketch);
        }
        Self::decode_compact_body(input, header, sketch)
    }

    fn decode_compact_body(
        input: &mut BytesReader<'_>,
        header: Header,
        mut sketch: Self,
    ) -> Result<Self, Error> {
        let total_weight = read_total_weight(input)?;
        let k = usize::from(header.k);
        let base_capacity = 2 * k;
        let base_count = (total_weight % base_capacity as u64) as usize;
        let occupied = total_weight / base_capacity as u64;
        let num_upper_levels = (u64::BITS - occupied.leading_zeros()) as usize;

        let min = T::deserialize_value(input)?;
        let max = T::deserialize_value(input)?;
        if min > max {
            return Err(Error::deserial("sketch minimum exceeds its maximum"));
        }

        let mut levels = Vec::with_capacity(1 + num_upper_levels);
        for (level, size) in level_sizes(base_count, occupied, num_upper_levels, k).enumerate() {
            let mut items = Vec::with_capacity(size.min(input.len() / size_of::<T>().max(1)));
            for index in 0..size {
                let item = T::deserialize_value(input).map_err(|error| {
                    error
                        .with_context("Classic Quantiles level", level)
                        .with_context("item index", index)
                })?;
                if item < min || item > max {
                    return Err(Error::deserial(format!(
                        "item outside sketch extrema in level {level}"
                    )));
                }
                items.push(item);
            }
            validate_level(&items, level, header.flags)?;
            levels.push(items);
        }
        if occupied == 0 && !(levels[0].contains(&min) && levels[0].contains(&max)) {
            return Err(Error::deserial(
                "an exact sketch must retain both stream extrema",
            ));
        }
        sketch.total_weight = total_weight;
        sketch.min_item = Some(min);
        sketch.max_item = Some(max);
        sketch.levels = levels;
        Ok(sketch)
    }
}

fn level_sizes(
    base_count: usize,
    occupied: u64,
    num_upper_levels: usize,
    k: usize,
) -> impl Iterator<Item = usize> {
    // Bit i marks a level of k items of weight 2^(i + 1).
    iter::once(base_count)
        .chain((0..num_upper_levels).map(move |bit| if occupied & (1 << bit) != 0 { k } else { 0 }))
}

fn validate_level<T: Ord>(items: &[T], level: usize, flags: u8) -> Result<(), Error> {
    if (level > 0 || flags & FLAG_ORDERED != 0) && !items.is_sorted() {
        return Err(Error::deserial(format!(
            "items in level {level} must be sorted"
        )));
    }
    Ok(())
}

impl QuantilesSketch<QuantilesFloat<f64>> {
    fn decode_doubles(input: &mut BytesReader<'_>) -> Result<Self, Error> {
        let header = parse_header(input)?;
        let mut sketch = Self::new(header.k).map_err(|error| Error::deserial(error.message()))?;
        if header.is_empty {
            return Ok(sketch);
        }
        if header.compact {
            return Self::decode_compact_body(input, header, sketch);
        }
        let total_weight = read_total_weight(input)?;
        if total_weight > i64::MAX as u64 {
            return Err(Error::deserial(
                "noncompact total weight must fit in an i64",
            ));
        }
        let k = usize::from(header.k);
        let base_capacity = 2 * k;
        let base_count = (total_weight % base_capacity as u64) as usize;
        let occupied = total_weight / base_capacity as u64;
        let num_upper_levels = (u64::BITS - occupied.leading_zeros()) as usize;
        // Java's base starts at four slots and grows to twice k.
        let base_slots = if total_weight <= k as u64 {
            base_count.next_power_of_two().max(4)
        } else {
            base_capacity
        };
        let expected_bytes = num_upper_levels
            .checked_mul(k)
            .and_then(|upper| upper.checked_add(base_slots))
            .and_then(|slots| slots.checked_add(2))
            .and_then(|slots| slots.checked_mul(size_of::<f64>()))
            .ok_or_else(|| Error::deserial("noncompact item payload size overflows usize"))?;
        let payload = input
            .read_slice(expected_bytes)
            .map_err(insufficient_data("noncompact Classic Quantiles payload"))?;
        let decode_slot = |slot: &[u8]| {
            let value = f64::from_le_bytes(slot.try_into().expect("one double slot"));
            QuantilesFloat::<f64>::new(value)
                .map_err(|_| Error::deserial("floating-point item must not be NaN"))
        };
        let min = decode_slot(&payload[..size_of::<f64>()])?;
        let max = decode_slot(&payload[size_of::<f64>()..2 * size_of::<f64>()])?;
        if min > max {
            return Err(Error::deserial("sketch minimum exceeds its maximum"));
        }

        let mut rest = &payload[2 * size_of::<f64>()..];
        let mut levels = Vec::with_capacity(1 + num_upper_levels);
        for (level, size) in level_sizes(base_count, occupied, num_upper_levels, k).enumerate() {
            let slots = if level == 0 { base_slots } else { k };
            let (data, remaining) = rest.split_at(slots * size_of::<f64>());
            rest = remaining;
            let mut items = Vec::with_capacity(size);
            for slot in data[..size * size_of::<f64>()].chunks_exact(size_of::<f64>()) {
                let item = decode_slot(slot)?;
                if item < min || item > max {
                    return Err(Error::deserial(format!(
                        "item outside sketch extrema in level {level}"
                    )));
                }
                items.push(item);
            }
            validate_level(&items, level, header.flags)?;
            levels.push(items);
        }
        if occupied == 0 && !(levels[0].contains(&min) && levels[0].contains(&max)) {
            return Err(Error::deserial(
                "an exact sketch must retain both stream extrema",
            ));
        }
        sketch.total_weight = total_weight;
        sketch.min_item = Some(min);
        sketch.max_item = Some(max);
        sketch.levels = levels;
        Ok(sketch)
    }
}

/// A deserializer for compact and noncompact Classic Quantiles doubles images.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct QuantilesDeserializer {
    _private: (),
}

impl QuantilesDeserializer {
    /// Creates a version `3` doubles deserializer for `QuantilesSketch<QuantilesFloat<f64>>`.
    pub fn doubles() -> Self {
        Self { _private: () }
    }
}

impl Deserializer<QuantilesSketch<QuantilesFloat<f64>>> for QuantilesDeserializer {
    fn deserialize(self, bytes: &[u8]) -> Result<QuantilesSketch<QuantilesFloat<f64>>, Error> {
        BytesReader::decode_complete(bytes, "Classic Quantiles", QuantilesSketch::decode_doubles)
    }
}

impl FrameDeserializer<QuantilesSketch<QuantilesFloat<f64>>> for QuantilesDeserializer {
    fn deserialize_frame(
        self,
        bytes: &[u8],
    ) -> Result<(QuantilesSketch<QuantilesFloat<f64>>, &[u8]), Error> {
        BytesReader::decode_frame(bytes, QuantilesSketch::decode_doubles)
    }
}
