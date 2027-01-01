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
use crate::codec::Value;
use crate::codec::assert::ensure_preamble_longs_in;
use crate::codec::assert::ensure_serial_version_is;
use crate::codec::assert::insufficient_data;
use crate::codec::family::Family;
use crate::common::NonNanFloat;
use crate::error::Error;
use crate::quantiles::QuantilesSketch;

const SERIAL_VERSION: u8 = 3;
const EMPTY_PREAMBLE_LONGS: u8 = 1;
const NONEMPTY_PREAMBLE_LONGS: u8 = 2;
const FLAG_READ_ONLY: u8 = 1 << 1;
const FLAG_EMPTY: u8 = 1 << 2;
const FLAG_COMPACT: u8 = 1 << 3;
const FLAG_ORDERED: u8 = 1 << 4;

struct Header {
    k: u16,
    total_weight: u64,
    ordered: bool,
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
    let total_weight = if flags & FLAG_EMPTY != 0 {
        // Java direct compact can declare two longs for an eight-byte empty sketch.
        ensure_preamble_longs_in(
            &[EMPTY_PREAMBLE_LONGS, NONEMPTY_PREAMBLE_LONGS],
            preamble_longs,
        )?;
        0
    } else {
        ensure_preamble_longs_in(&[NONEMPTY_PREAMBLE_LONGS], preamble_longs)?;
        let weight = input
            .read_u64_le()
            .map_err(insufficient_data("total weight"))?;
        if weight == 0 {
            return Err(Error::deserial(
                "a nonempty sketch must have positive total weight",
            ));
        }
        weight
    };
    Ok(Header {
        k,
        total_weight,
        ordered: flags & FLAG_ORDERED != 0,
        compact: flags & FLAG_COMPACT != 0,
    })
}

impl<T> QuantilesSketch<T> {
    /// Deserializes one complete sketch image with the supplied deserializer.
    ///
    /// # Deserializers
    ///
    /// * [`QuantilesDeserializer`], created with [`QuantilesDeserializer::doubles()`], decodes the
    ///   entire slice as one compact or noncompact version `3` `f64` Classic Quantiles image. It
    ///   rejects trailing bytes and returns a `QuantilesSketch<NonNanFloat<f64>>`.
    ///
    /// # Errors
    ///
    /// Returns any error produced by `deserializer`. The built-in deserializer returns
    /// [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the image is truncated,
    /// malformed, violates the sketch's invariants, or contains trailing bytes.
    ///
    /// # Examples
    ///
    /// ```
    /// use datasketches::quantiles::QuantilesDeserializer;
    /// use datasketches::quantiles::QuantilesSketch;
    ///
    /// let bytes = [1, 3, 8, 4, 128, 0, 0, 0]; // Empty noncompact doubles image.
    /// let sketch = QuantilesSketch::deserialize_with(&bytes, QuantilesDeserializer::doubles())?;
    /// assert!(sketch.is_empty());
    /// # Ok::<(), datasketches::error::Error>(())
    /// ```
    pub fn deserialize_with<D: Deserializer<Self>>(
        bytes: &[u8],
        deserializer: D,
    ) -> Result<Self, Error> {
        deserializer.deserialize(bytes)
    }

    /// Deserializes one frame with the supplied deserializer.
    ///
    /// # Deserializers
    ///
    /// * [`QuantilesDeserializer`], created with [`QuantilesDeserializer::doubles()`], reads one
    ///   compact or noncompact version `3` `f64` Classic Quantiles frame and returns the pair
    ///   `(sketch, remaining)`, where `sketch` is a `QuantilesSketch<NonNanFloat<f64>>` and
    ///   `remaining` contains the unread bytes.
    ///
    /// # Errors
    ///
    /// Returns any error produced by `deserializer`. The built-in deserializer returns
    /// [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) if the leading frame is
    /// truncated, malformed, or violates the sketch's invariants.
    pub fn deserialize_frame_with<D: FrameDeserializer<Self>>(
        bytes: &[u8],
        deserializer: D,
    ) -> Result<(Self, &[u8]), Error> {
        deserializer.deserialize_frame(bytes)
    }
}

impl<T: Value + Ord> QuantilesSketch<T> {
    /// Serializes this sketch into bytes in ordered compact version `3` format.
    ///
    /// # Panics
    ///
    /// Panics if encoding an item exceeds a length limit of its [`Value`] implementation (for
    /// example, a `String` longer than `u32::MAX` bytes).
    ///
    /// # Cross-language compatibility
    ///
    /// The serialized data can be read by other DataSketches implementations when the
    /// [item encoding and ordering](Value) match. DataSketches Java requires the total weight to
    /// fit in an `i64`.
    pub fn serialize(&self) -> Vec<u8> {
        let (preamble_longs, flags, num_values) = if self.is_empty() {
            (
                EMPTY_PREAMBLE_LONGS,
                FLAG_COMPACT | FLAG_ORDERED | FLAG_EMPTY,
                0,
            )
        } else {
            (
                NONEMPTY_PREAMBLE_LONGS,
                FLAG_COMPACT | FLAG_ORDERED,
                self.num_retained() + 2,
            )
        };
        let mut bytes =
            BytesWriter::with_capacity_for::<T>(usize::from(preamble_longs) * 8, num_values);
        bytes.write_u8(preamble_longs);
        bytes.write_u8(SERIAL_VERSION);
        bytes.write_u8(Family::QUANTILES.id);
        bytes.write_u8(flags);
        bytes.write_u16_le(self.k());
        bytes.write_u16_le(0);

        if let Some((min, max)) = self.min_item().zip(self.max_item()) {
            bytes.write_u64_le(self.total_weight());
            min.encode(&mut bytes);
            max.encode(&mut bytes);

            let mut base: Vec<_> = self.levels[0].iter().collect();
            base.sort_unstable();
            for item in base.into_iter().chain(self.levels[1..].iter().flatten()) {
                item.encode(&mut bytes);
            }
        }
        bytes.into_bytes()
    }

    /// Deserializes one complete compact version `3` Classic Quantiles image.
    ///
    /// The input slice must contain exactly one serialized image. Use [`Self::deserialize_frame`]
    /// for a concatenated or padded buffer.
    ///
    /// This method reads compact images directly for any supported item type, including
    /// `NonNanFloat<f64>`. To also accept noncompact `f64` images, use [`Self::deserialize_with`]
    /// with [`QuantilesDeserializer::doubles()`].
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) for noncompact,
    /// truncated, or malformed images, invalid sketch contents, or trailing bytes. Errors from
    /// [`Value::decode`] are propagated.
    ///
    /// # Cross-language compatibility
    ///
    /// Also accepts data serialized by other DataSketches implementations when the image is compact
    /// and the [item encoding and ordering](Value) match.
    pub fn deserialize(bytes: &[u8]) -> Result<Self, Error> {
        BytesReader::decode_complete(bytes, "Classic Quantiles", Self::decode_compact)
    }

    /// Deserializes a compact version `3` frame and returns the sketch and remaining bytes.
    ///
    /// This method reads compact frames directly for any supported item type, including
    /// `NonNanFloat<f64>`. To also accept noncompact `f64` frames, use
    /// [`Self::deserialize_frame_with`] with [`QuantilesDeserializer::doubles()`].
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::InvalidData`](crate::error::ErrorKind::InvalidData) for a noncompact,
    /// truncated, or malformed frame or invalid sketch contents. Errors from [`Value::decode`] are
    /// propagated.
    pub fn deserialize_frame(bytes: &[u8]) -> Result<(Self, &[u8]), Error> {
        BytesReader::decode_frame(bytes, Self::decode_compact)
    }

    fn decode_compact(input: &mut BytesReader<'_>) -> Result<Self, Error> {
        let header = parse_header(input)?;
        if !header.compact {
            return Err(Error::deserial(
                "noncompact Classic Quantiles images require QuantilesSketch<NonNanFloat<f64>> \
                 with QuantilesDeserializer::doubles()",
            ));
        }
        Self::decode_body(input, header)
    }

    fn decode_body(input: &mut BytesReader<'_>, header: Header) -> Result<Self, Error> {
        let mut sketch = Self::new(header.k).map_err(|error| Error::deserial(error.message()))?;
        let total_weight = header.total_weight;
        if total_weight == 0 {
            return Ok(sketch);
        }
        let k = usize::from(header.k);
        let base_capacity = 2 * k;
        let base_count = (total_weight % base_capacity as u64) as usize;
        let occupied = total_weight / base_capacity as u64;
        let num_upper_levels = (u64::BITS - occupied.leading_zeros()) as usize;

        let mut payload;
        let (input, base_slots) = if header.compact {
            (input, base_count)
        } else {
            let (bytes, slots) = read_noncompact_payload(input, total_weight, k, num_upper_levels)?;
            payload = BytesReader::new(bytes);
            (&mut payload, slots)
        };
        let min = T::decode(input)?;
        let max = T::decode(input)?;
        if min > max {
            return Err(Error::deserial("sketch minimum exceeds its maximum"));
        }

        // Bit i marks a level of k items of weight 2^(i + 1).
        let upper_sizes =
            (0..num_upper_levels).map(|bit| if occupied & (1 << bit) != 0 { k } else { 0 });
        let mut levels = Vec::with_capacity(1 + num_upper_levels);
        for (level, size) in iter::once(base_count).chain(upper_sizes).enumerate() {
            let items = input
                .read_values::<T>(size)
                .map_err(|error| error.with_context("Classic Quantiles level", level))?;
            if items.iter().any(|item| *item < min || *item > max) {
                return Err(Error::deserial(format!(
                    "item outside sketch extrema in level {level}"
                )));
            }
            if !header.compact {
                // Java reserves slots for the unused base capacity and every empty upper level.
                let slots = if level == 0 { base_slots } else { k };
                input.advance((slots - size) * size_of::<f64>());
            }
            if (level > 0 || header.ordered) && !items.is_sorted() {
                return Err(Error::deserial(format!(
                    "items in level {level} must be sorted"
                )));
            }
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

impl QuantilesSketch<NonNanFloat<f64>> {
    fn decode_doubles(input: &mut BytesReader<'_>) -> Result<Self, Error> {
        let header = parse_header(input)?;
        Self::decode_body(input, header)
    }
}

fn read_noncompact_payload<'a>(
    input: &mut BytesReader<'a>,
    total_weight: u64,
    k: usize,
    num_upper_levels: usize,
) -> Result<(&'a [u8], usize), Error> {
    if total_weight > i64::MAX as u64 {
        return Err(Error::deserial(
            "noncompact total weight must fit in an i64",
        ));
    }
    // Java's base starts at four slots and grows to twice k.
    let base_slots = if total_weight <= k as u64 {
        (total_weight as usize).next_power_of_two().max(4)
    } else {
        2 * k
    };
    // At most 62 upper levels, 2 * k base slots and two extrema, with k <= 32768.
    let expected_bytes = (num_upper_levels * k + base_slots + 2) * size_of::<f64>();
    let payload = input
        .read_slice(expected_bytes)
        .map_err(insufficient_data("noncompact Classic Quantiles payload"))?;
    Ok((payload, base_slots))
}

/// A format-specific deserializer for Classic Quantiles images.
///
/// [`QuantilesDeserializer::doubles()`] creates a deserializer specialized for `f64` images. It
/// implements [`Deserializer`] and [`FrameDeserializer`] for `QuantilesSketch<NonNanFloat<f64>>`
/// and accepts both compact and noncompact version `3` layouts.
///
/// # Cross-language compatibility
///
/// Both layouts are compatible with version `3` images produced by DataSketches Java's
/// `QuantilesDoublesSketch`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct QuantilesDeserializer {}

impl QuantilesDeserializer {
    /// Creates a [`QuantilesDeserializer`] specialized for compact and noncompact version `3` `f64`
    /// (`NonNanFloat<f64>`) Classic Quantiles images.
    ///
    /// The noncompact layout reserves fixed-width `f64` slots for unused capacity and empty levels,
    /// so it applies only to `NonNanFloat<f64>` items. Compact images can also be read directly
    /// with [`QuantilesSketch::deserialize`] or [`QuantilesSketch::deserialize_frame`].
    pub fn doubles() -> Self {
        Self {}
    }
}

impl Deserializer<QuantilesSketch<NonNanFloat<f64>>> for QuantilesDeserializer {
    fn deserialize(self, bytes: &[u8]) -> Result<QuantilesSketch<NonNanFloat<f64>>, Error> {
        BytesReader::decode_complete(bytes, "Classic Quantiles", QuantilesSketch::decode_doubles)
    }
}

impl FrameDeserializer<QuantilesSketch<NonNanFloat<f64>>> for QuantilesDeserializer {
    fn deserialize_frame(
        self,
        bytes: &[u8],
    ) -> Result<(QuantilesSketch<NonNanFloat<f64>>, &[u8]), Error> {
        BytesReader::decode_frame(bytes, QuantilesSketch::decode_doubles)
    }
}
