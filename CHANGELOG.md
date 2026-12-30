# CHANGELOG

All significant changes to this project will be documented in this file.

## Unreleased

### New features

* Add `aos::FdtSketch` and `aos::Group` for Frequent Distinct Tuples analysis over an `ArrayOfStringsSketch`, with `new`, `with_threshold_rse`, and `with_seed` constructors, `update(&[T])` ingesting a tuple as both key and summary, and `result` / `result_with_sep` returning per-primary-key distinct-count groups (count, estimate, upper/lower bounds, fraction, and relative standard error). `FdtSketch` reuses the compact ArrayOfStrings binary format and shares `aos` fixtures, so no new feature or wire format is introduced.

## v0.8.0 (2026-12-30)

### Breaking changes

* Replace `hash::value::Value<T, S>`, `HashStrategy`, and the strategy marker types with distinct structs `CanonicalFloat`, `NaturalExtend`, `SignExtend`, and `RawBytes` in their respective `hash::value` submodules. `RawBytes<T>` now accepts any `T: AsRef<[u8]>`, and `CanonicalFloat` implements `PartialEq`, `Eq`, and `Hash` using canonical float bits. These wrappers no longer implement `PartialOrd` or `Ord`; keep underlying values for sorting or ordered collections and wrap them when updating or querying a sketch. For custom input encodings, implement `std::hash::Hash` on your own wrapper.
* Consolidate non-default sketch deserialization entry points (`deserialize_with_seed`, `deserialize_f32`, `deserialize_compat`, and `deserialize_with_kernel`) into `deserialize_with` and `deserialize_frame_with` using dedicated deserializer types (`codec::SeededDeserializer`, `tdigest::TDigestDeserializer`, `ddsketch::DatadogDeserializer`, and `density::DensityDeserializer`), and rename `DdSketch::serialize_compat` to `DdSketch::serialize_datadog_binary`.
* Replace `codec::SketchBytes` and `codec::SketchSlice` with `codec::BytesWriter` and `codec::BytesReader`. `BytesWriter` renames `write(&[u8])` to `write_slice(&[u8])` (update existing calls so they do not resolve to `std::io::Write::write`) and adds `new`, `len`, `is_empty`, `as_slice`, `as_mut_vec`, `std::io::Write`, `AsRef<[u8]>`, and `Vec<u8>` conversions. `BytesReader` returns `Result<_, Error>` directly from inherent read methods instead of `std::io::Result<_>`, and adds `len`, `is_empty`, `read_slice`, `From<&[u8]>`, `std::io::Read`, and `'a`-lifetime `remaining()`.
* Replace `kll::KllFloat` and `req::ReqFloat` with `common::NonNanFloat`. Use the same wrapper for non-NaN `f32` and `f64` items in KLL, REQ, Classic Quantiles, and Frequent Items.
* Replace `FrequentItemValue`, `KllValue`, `ReqValue`, and `TupleSummaryValue` with `codec::Value`. Implement `encode(&self, &mut BytesWriter)` and `decode(&mut BytesReader<'_>) -> Result<Self, Error>` once per value type; built-in implementations cover `i32`, `i64`, `u32`, `u64`, `f32`, `f64`, `NonNanFloat<f32>`, `NonNanFloat<f64>`, and `String` across KLL, REQ, Classic Quantiles, Frequent Items, and Tuple.
* Replace the `aod::ArrayOfDoubles*` API with `aod::ArrayOfNumbers*` for `f32` and `f64` summaries. To migrate, rename `ArrayOfDoubles` to `ArrayOfNumbers`, call `build::<f64>()` on `ArrayOfNumbersSketchBuilder` and `ArrayOfNumbersUnionBuilder`, and use `f64` as the element type in generic APIs. For `ArrayOfNumbersIntersection<T, Combine>`, pass a function or closure implementing `Fn(&mut [T], &[T])` in place of an `ArrayOfDoublesCombiner` implementation. Compact images store the element count without a type tag, so deserialize with the matching `CompactArrayOfNumbersSketch<T>`.
* Replace Tuple's `SummaryPolicy`, `SummaryUpdatePolicy`, `SummaryCombinePolicy`, `DefaultUpdatePolicy`, and `DefaultUnionPolicy` with functions chosen at construction. For additive summaries, use `TupleSketchBuilder::default().build::<S>()` and `TupleUnionBuilder::default().build::<S>()`. For custom summaries, use `.build_with(create_summary, apply_update)` on the sketch builder, `.build_with(combine_summaries)` on the union builder, and `TupleIntersection::new(combine_summaries)` for intersections. Explicit types are `TupleSketch<S, Init, Update>`, `TupleUnion<S, Combine>`, and `TupleIntersection<S, Combine>`. Omit the function types for additive sketches and unions.
* Reject trailing bytes with `InvalidData` in `deserialize` and `deserialize_with` across all sketch families (previously only `DdSketch`, `DensitySketch`, `KllSketch`, and `UddSketch` rejected trailing bytes). Callers decoding from padded buffers or concatenated records should migrate to `deserialize_frame(&bytes)` or `deserialize_frame_with(&bytes, deserializer)`.
* `HllSketch::deserialize` now requires the full updatable physical layout for empty `LIST` images (8 empty slots) and `HLL4` images with zero auxiliary entries (reserved zeroed auxiliary table), and bounds updatable `HLL4` `lg_arr` by `lg_config_k + 1`. This breaks non-compact `HLL4` images written by `datasketches <= 0.3.0` without a reserved auxiliary table.

### New features

* Add `CpcUnion::{is_empty, estimate, lower_bound, upper_bound, update_serialized}` to query merged cardinality and merge serialized `CpcSketch` images directly without constructing an intermediate `CpcSketch`.
* Add `DdSketch::merge_datadog_binary` to merge sketches in Datadog's compact binary format directly into an existing sketch.
* Add `kolmogorov_smirnov::{distance, threshold, test}` to compare distributions within and across KLL and Classic Quantiles sketches.
* Add `TupleSketchView::filter`, `ArrayOfNumbersSketchView::filter`, and `ArrayOfStringsSketchView::filter` to create compact sketches from entries matching a summary predicate while preserving sampling metadata.
* Add `aos` (`ArrayOfStringsSketch`, `ArrayOfStringsUnion`, `ArrayOfStringsIntersection`, `ArrayOfStringsANotB`, `ArrayOfStringsSummary`, and `CompactArrayOfStringsSketch`) for Theta distinct-count estimation with a variable-size array of UTF-8 string summaries attached to each retained key, sharing the compact Tuple binary format with DataSketches Java, C++, and Go, including cross-language multi-string key hashing.
* Add `kll::SortedView::iter` to read items in sorted order with their individual integer weights.
* Add `UddSketch::serialize_compressed` to reduce the size of sketches with many nearby weighted buckets. Upgrade readers to support version 2 before enabling compression. `UddSketch::serialize` continues to write version 1.
* Add `UddSketch::merge_all` to combine an iterator of owned partial sketches.
* Add Classic Quantiles (`QuantilesSketch`, `quantiles` feature) for ordered items, with exact extrema, merging across precisions, compact interchange with DataSketches Java and C++, and `QuantilesDeserializer::doubles()` for reading both compact and noncompact `f64` images.
* Add `with_random_seed` on `KllSketch`, `ReqSketch`, `QuantilesSketch`, and `DensitySketch` to configure each sketch's internal compaction RNG seed for reproducible builds and merges.
* Add `codec::Deserializer<T>`, `codec::FrameDeserializer<T>`, `codec::SeededDeserializer`, `ddsketch::DatadogDeserializer`, `density::DensityDeserializer`, `quantiles::QuantilesDeserializer`, and `tdigest::TDigestDeserializer`, and add `deserialize_frame` (plus `deserialize_with` and `deserialize_frame_with` where options apply) across all 16 self-delimiting sketch families (every family except `DensitySketch`) to decode consecutive or embedded sketches directly from `&[u8]`.

### Improvements

* Implement `Clone` for `ThetaSketch`, `ThetaUnion`, `ThetaIntersection`, `ArrayOfNumbersSketch`, `ArrayOfNumbersUnion`, `ArrayOfNumbersIntersection`, `TupleSketch`, `TupleUnion`, `TupleIntersection`, and `ReqSketchIterator`, and implement `PartialEq`, `Eq`, and `Hash` for `ThetaEntry`, `TupleEntry`, `ArrayOfStringsEntry`, and `ArrayOfStringsSummary`.
* Add cardinality and bound query methods (`theta`, `is_estimation_mode`, `estimate`, `lower_bound`, `upper_bound`) across `ThetaSketchView`, `TupleSketchView`, `ArrayOfNumbersSketchView`, and `ArrayOfStringsSketchView`, and add `new()` constructors to parameterless Theta-family operators (`ThetaIntersection`, `ThetaANotB`, `ThetaJaccardSimilarity`, `TupleANotB`, `TupleJaccardSimilarity`, `ArrayOfNumbersANotB`, and `ArrayOfStringsANotB`).
* Relax trait bounds on `ReqSketch::serialize` and `FrequentItemsSketch::serialize` to require only `T: codec::Value` instead of `Clone + Ord` or `Eq + Hash`.
* Preserve exact `min_value`, `max_value`, and `sum` when `DdSketch<f64>` reads, writes, or merges sketches whose bucket weights all round to `0.0` in Datadog's compact binary format. `is_empty()` still returns `true` for zero total bucket weight.

### Performance improvements

* Speed up `HllSketch` updates in sparse set mode, for high-cardinality `HllType::Hll8` streams, and for coupon batches applied to merged dense `HllType::Hll8` sketches.
* Speed up `ArrayOfNumbersIntersection` for overlapping sketches and reduce temporary memory for wide summaries.
* Speed up `ThetaIntersection` and `TupleIntersection` when the first input is a large compact sketch.
* Avoid cloning discarded heap-backed summaries when `TupleUnion::to_sketch` trims a result to its nominal size.
* Avoid cloning incoming summaries for shared keys in `TupleUnion`, subsequent inputs to `TupleIntersection`, and entries excluded by `TupleANotB`.
* Speed up `UddSketch::quantiles` for percentile grids and batches of upper-tail ranks on populated sketches.
* Speed up `UddSketch` updates on uniform, heavy-tailed, and mixed-sign data, grouped aggregation over many distinct values, merges of many small partial sketches, and median queries over many buckets.
* Speed up native `DdSketch::<u64>::deserialize` on populated sketches.
* Speed up large weighted updates to populated KLL sketches and reduce temporary allocations.
* Speed up `HllUnion::to_sketch` and `HllUnion::serialize` when converting dense unions to `HllType::Hll4` or `HllType::Hll6`, and speed up the first query after merging dense sketches.
* Speed up `CountMinSketch::update` and `CountMinSketch::estimate` for integer items.

### Bug fixes

* Theta, Tuple, and ArrayOfNumbers sketch and union builders now reject sampling probabilities below `2^-63` with `InvalidArgument`. Such probabilities produced a zero threshold, causing `NaN` estimates, panics in bound queries, and unreadable serialized sketches.
* `HllSketch` now reads HLL8 union results from older Java and C++ versions without mistaking nonempty sketches for empty ones or skipping them during merges.
* `KllSketch::deserialize` and `KllSketch::deserialize_frame` now return `InvalidData` when a single-level exact-mode image omits its serialized `min_item` or `max_item` from the retained items.
* `CpcWrapper::new` now validates CPC compressed preamble coupon counts and flavor flags consistently with `CpcSketch::deserialize`, rejecting corrupt images with contradictory empty/table/window flags or out-of-range coupon counts.
* `CpcSketch` now supports dense sets of surprising values at small `lg_k` during updates and deserialization. `CpcSketch` and `CpcWrapper` reject sliding windows that extend past the last column.
* `CompactThetaSketch` and `CompactTupleSketch` now reject ordered images with duplicate or descending hashes. Compressed Theta images are always decoded as ordered, even when the ordered flag is clear.
* Theta and Tuple intersections and set differences now reject non-empty inputs with a mismatched seed hash even when the result is already known to be empty. Failed intersection updates preserve the previous result.
* At very small sampling probabilities, non-empty Theta, Tuple, and ArrayOfNumbers sketches now return a positive upper bound for zero retained entries and a corrected lower bound for one retained entry.
* `FrequentItemsSketch` now allocates storage based on the number of retained items when deserializing, while preserving the reported map size. It rejects duplicate keys and inconsistent weights for sketches with zero error.
* `TDigest` and `TDigestMut` deserializers now validate payload length before allocating centroid storage for reference compatibility images.
* `KllSketch` and `FrequentItemsSketch` now panic if a `String` exceeds `u32::MAX` bytes, preventing a truncated length prefix.
* `ReqSketch::deserialize` and `ReqSketch::deserialize_frame` now limit the number of items decoded from compactor counts, including for custom values encoded with zero bytes.
* `KllSketch::merge` now traverses unsorted level 0 in reverse insertion order to match serialization and peer implementations.
* `CpcSketch::deserialize` now initializes HIP state properly for empty images that omit HIP fields, fixing `+inf` cardinality estimates after subsequent updates.
* `ThetaSketchBuilder`, `ThetaUnionBuilder`, `TupleSketchBuilder`, `TupleUnionBuilder`, `ArrayOfNumbersSketchBuilder`, and `ArrayOfNumbersUnionBuilder` now accept `lg_k = 4` (16 nominal entries), the minimum used by DataSketches Java, C++, and Go. `lg_k` below 4 is still rejected. Sketches with `lg_k` of 5 or more are unchanged.
* `CompactTupleSketch::deserialize` and `CompactTupleSketch::deserialize_frame` now reject malformed empty images with `InvalidData`. Empty sketches require a single-word preamble, and version 3 also checks the unused byte and flags while allowing either ordering and any seed hash.
* `CountMinSketch::lower_bound` now subtracts the error allowance from the estimate and clamps at zero for nonnegative estimates, and `CountMinSketch::upper_bound` now returns the estimate itself. Previously `lower_bound` returned the estimate and `upper_bound` added the error allowance, which inverted the one-sided overestimation error of Count-Min sketches.

## v0.7.1 (2026-12-04)

### New features

* Add `ArrayOfDoublesSketch`, `CompactArrayOfDoublesSketch`, `ArrayOfDoublesUnion` (including direct compact result serialization via `ArrayOfDoublesUnion::serialize`), `ArrayOfDoublesIntersection`, and `ArrayOfDoublesANotB` behind the standalone `aod` feature for Theta-style distinct counts with contiguous fixed-size `f64` vector summaries, checked `num_values` compatibility, and cross-language compact serialization.
* Add `DdSketch`, `DdSketchBuilder`, `DdSketchIter`, `DdSketchWeight`, `MappingKind`, and `StoreKind` behind the `ddsketch` feature for mergeable quantile estimation over `f64` streams with relative-value error guarantees, exact summary statistics (`min_value`, `max_value`, `sum`), configurable logarithmic or interpolated index mappings, bounded collapsing dense and sparse stores, integer (`u64`) and fractional (`f64`) weighted updates, bucket iteration, experimental native serialization (`Family::DDSKETCH`), and Java/Go compact wire interchange via `serialize_compat` and `deserialize_compat`.
* Add `UddSketch` behind the `uddsketch` feature for reproducible quantile estimation over finite `f64` streams via uniform bucket collapsing, with weighted updates, order- and merge-tree-invariant merging, exact zero and extrema tracking, a queryable adaptive relative-value error bound, and experimental native serialization (`Family::UDDSKETCH`).
* Add `HllSketch::update_with_coupons` for updating a sketch with a sequence of coupons. It leaves the sketch in the same state as calling `update_with_coupon` for each coupon in order, and is faster for batches once the sketch is dense.
* Add `DensitySketch`, `Kernel`, `GaussianKernel`, `DensityValue`, and `DensitySketchIter` behind the `density` feature for streaming kernel density estimation and coreset construction over multidimensional `f32` and `f64` vectors, with custom kernel support, merging, iteration, and cross-language serialization.
* Add `KllSketch::update_with_weight` for updating a sketch with an item repeated a given number of times.

### Performance improvements

* Speed up `BloomFilter::contains`, `BloomFilter::insert`, `BloomFilter::contains_and_insert`, `CountMinSketch::update`, `CountMinSketch::estimate`, `XorFilter::contains`, and `XorFilterBuilder` item updates on variable-length byte-slice and string inputs (including `raw_bytes`), particularly on negative `BloomFilter::contains` queries, as well as `XorFilter::contains` on integer and 32-byte inputs.
* Speed up `CpcSketch::serialize` for sketches of intermediate cardinality, such as 4,096 distinct values at `lg_k = 14`.
* Speed up `CpcUnion::update` when merging high-cardinality sketches at equal or mixed precisions, and reduce temporary allocations when an empty union adopts a high-cardinality sketch with `lg_k` at or below the union's precision.
* Avoid heap allocation in empty and low-cardinality `HllSketch` and `HllUnion` instances (up to seven distinct values), where `HllSketch::estimated_size` and `HllUnion::estimated_size` now return `0`.
* Speed up `HllSketch::update`, `Coupon::from_value`, `CpcSketch::update`, `ThetaSketch::update`, `TupleSketch::update`, and `FrequentItemsSketch::update` for byte-slice and string inputs (including `raw_bytes`), particularly on short and variable-length keys, as well as `CpcSketch::update` and `TupleSketch::update` on integer keys.
* Speed up `HllSketch::update` and `HllSketch::update_with_coupon` on dense `HllType::Hll4` and `HllType::Hll6` sketches.
* Speed up `HllUnion::update` when merging a high-cardinality `HllType::Hll8` sketch into a lower-precision union or downsizing a populated union to a smaller `lg_k`.
* Speed up `HllUnion::update` when merging low-cardinality sketches into a high-cardinality union.
* Speed up multi-level `KllSketch::merge` and `KllSketch::deserialize` on populated sketches, along with `KllFloat` sketches across merges and queries that build a sorted view (`sorted_view`, non-endpoint `quantile`, `quantiles`, `cdf`, and `pmf`).

### Bug fixes

* `KllSketch` and `kll::SortedView` now retain the exact stream minimum and maximum with unit weight in their query distribution when compaction discards an endpoint, so `rank`, `cdf`, `pmf`, and near-endpoint `quantile` and `quantiles` queries stay consistent with `min_item` and `max_item`; `kll::SortedView::len` may accordingly exceed `KllSketch::num_retained` by up to `2`.
* `HllSketch::deserialize` now returns `InvalidData` when a dense `HllType::Hll8` image contains a register value above 63.
* `HllSketch::serialize` and `HllUnion::serialize` now set the compact flag in serialized `HllType::Hll6` and `HllType::Hll8` HLL-mode headers, matching the compact wire format expected by cross-language DataSketches readers; deserialization continues to accept images with or without the flag.

## v0.7.0 (2026-11-19)

### Breaking changes

* `BloomFilterBuilder::with_accuracy` now sizes the filter for its integer hash count, correcting false-positive targets that previously produced undersized filters. Capacity and hash count can differ from earlier versions; to combine with an existing filter, use `with_size(existing.capacity(), existing.num_hashes())` and the same seed.
* `BloomFilter::capacity` now returns `u64` instead of `usize`; update callers expecting `usize` to use `u64` or convert explicitly.
* `BloomFilter::contains` and `BloomFilter::contains_and_insert` now take `item: T` (`T: Hash`) by value instead of `&T`, matching `BloomFilter::insert`. Pass `&item` to retain owned values such as `String` or `Vec<u8>` without cloning, and remove explicit turbofish type arguments (or change `T` to `&T`) on borrowed calls such as `contains::<u64>(&value)`.
* Fix 32-bit (`wasm32`) double hashing in `BloomFilter` to use the full 64-bit hash consistently with 64-bit targets, Java, C++, and Go. 64-bit targets and serialized formats are unchanged; rebuild or re-ingest filters created on 32-bit targets instead of mixing them across versions.
* Remove `BloomFilter::is_compatible`; handle `InvalidArgument` from `union`, `intersect`, or `difference`, or compare `capacity()`, `num_hashes()`, and `seed()` directly.
* `CountMinSketch::new` and `CountMinSketch::with_seed` now create serial version 2 sketches, require `num_hashes` in `1..=127`, and emit images that require a version 2 reader. Version 2 enables cross-language interchange when using `i64` counters and the documented input encodings, while existing version 1 images remain readable, updatable, and serializable as version 1. `CountMinSketch::merge` rejects mixing version 1 and version 2 sketches; upgrade readers before writers and rebuild persisted version 1 data from source items to merge it with new sketches.
* `CountMinSketch::decay` now returns `Result<(), Error>`, returning `InvalidArgument` without modifying the sketch when `decay` is NaN or outside `(0.0, 1.0]`.
* `CpcSketch::max_serialized_bytes` and `ReqSketch::serialized_size_bytes` are removed; serialize the sketch and inspect `len()` on the returned byte buffer when the encoded size is needed.
* `FrequentItemsSketch::update_with_count` and `FrequentItemsSketch::update_with_count_ref` are renamed to `update_with_weight` and `update_with_weight_ref` to match weighted update naming across the crate.
* `FrequentItemsSketch::num_active_items` is renamed to `num_retained` to match retained-entry naming across the crate; update callers of `num_active_items()` to call `num_retained()`.
* `KllSketch::n` and `ReqSketch::n` are renamed to `total_weight` to match stream-weight naming across the crate; update callers of `n()` to call `total_weight()`.
* `KllSketch::merge` now returns `()` instead of `Result<(), Error>` and panics without modifying the sketch if the combined stream weight exceeds `u64::MAX`.
* `ReqSketch::num_retained` now returns `usize` instead of `u32`, matching `KllSketch`, `ThetaSketch`, and `TupleSketch`.
* `ReqSketch::rank_lower_bound` and `ReqSketch::rank_upper_bound` now return `Result<f64, Error>`, returning `InvalidArgument` when `rank` is NaN or outside `[0.0, 1.0]` even on empty or exact-mode sketches.
* `ThetaJaccardSimilarity::compute` and `TupleJaccardSimilarity::compute` now return `datasketches::common::JaccardSimilarity` instead of `datasketches::thetacommon::JaccardSimilarity`, and `datasketches::thetacommon` is no longer part of the public API.
* Remove `PartialEq` from `BloomFilter`, `CountMinSketch`, `HllSketch`, `JaccardSimilarity`, and `KllSketch`.
* `SketchSlice::advance` now takes `n: usize` instead of `u64` and panics if `n > self.remaining().len()`.

### New features

* Add `XorFilter`, `XorFilterBuilder`, and `XorFilterType` behind the `xor` feature for immutable membership queries on values or precomputed hashes. Filters support 8-, 16-, and 32-bit fingerprints and can be serialized for later queries.
* Add `CpcUnion::serialize`, `HllUnion::serialize`, `ThetaUnion::serialize`, `ThetaUnion::serialize_compressed`, and `TupleUnion::serialize` to encode union results without calling `to_sketch`. Direct serialization avoids intermediate sketch allocations for `HllUnion` and `CpcUnion`, lets `HllUnion::serialize` target any `HllType` (`Hll4`, `Hll6`, or `Hll8`) at the union's effective `lg_k`, supports v4 compressed output via `ThetaUnion::serialize_compressed`, and encodes `TupleUnion` summaries without requiring `Clone` or cloning heap-backed summaries.
* Add `KllSketch::estimated_size` and `ReqSketch::estimated_size` to estimate sketch memory usage in bytes.
* Add `TDigest::num_retained` and `TDigestMut::num_retained` to report the number of retained entries or centroids in a t-digest.

### Improvements

* Implement `Clone` for `SketchBytes`, `SketchSlice`, `TDigest`, `ThetaSketchBuilder`, `TupleSketchBuilder`, and `TupleUnionBuilder`; `Default` for `SketchBytes`; `Eq` and `Hash` for `NumStdDev`, `ResizeFactor`, and `SearchCriteria`; and `Hash` for `ErrorType`, `HllType`, and `RankAccuracy`.
* Improve the readability of `Debug` output across sketches, filters, views, and stateful set operators, and implement `Debug` for `ReqSketchIterator`, `SketchBytes`, `SketchSlice`, and `TDigest`.

### Performance improvements

* Speed up `BloomFilter::contains`, `BloomFilter::insert`, and `BloomFilter::contains_and_insert` across filter saturation levels, particularly for primitive and scalar-wrapped integer inputs and multi-hash configurations; longer byte-slice inputs on CPUs with fast hardware dividers see smaller gains. For `contains_and_insert`, gains are larger on streams containing new keys than on repeated-key streams.
* Reduce `FrequentItemsSketch` update cost on streams of distinct items while growing toward `max_map_size`, particularly for keys such as strings or byte slices whose comparisons cost more than integers; updates once at capacity are unchanged.
* Speed up `HllUnion::update` when adopting a high-cardinality `HllType::Hll8` sketch within `lg_max_k` or merging multiple high-cardinality sketches before querying or serializing the union; workloads that query after every merge are roughly unchanged.
* Speed up `KllSketch::rank` in estimation mode while keeping exact-mode query latency unchanged.
* Speed up `TDigest` and `TDigestMut` queries for dense `cdf` and `pmf` split-point batches and scalar `rank` lookups, particularly on digests with repeated values, with roughly unchanged performance on sparse split-point batches.
* Speed up `CompactThetaSketch::serialize_compressed` and `CompactThetaSketch::deserialize` for compressed images while preserving the serialized format.
* Speed up `CompactTupleSketch` and `TupleUnion` serialization and `CompactTupleSketch` deserialization for primitive summaries and custom `TupleSummaryValue` implementations built on `SketchBytes` and `SketchSlice`.
* Speed up `ThetaSketch::compact` and `TupleSketch::compact` on populated sketches, along with ordered result generation across `ThetaUnion`, `TupleUnion`, `ThetaIntersection`, `TupleIntersection`, `ThetaANotB`, and `TupleANotB` for larger retained entry counts; sketches with very few retained entries are unchanged.
* Speed up `ThetaANotB::compute` and `TupleANotB::compute` when either input is unordered, while avoiding intermediate allocations when subtracting a mutable `ThetaSketch` or `TupleSketch` directly; pairs of ordered compact inputs are unchanged.

### Bug fixes

* `FrequentItemsSketch::deserialize` now returns `InvalidData` when an active item weight is zero or when the sum of active item weights and maximum error exceeds the declared stream weight.
* `ReqSketch::merge` now cascades compaction across newly grown levels when a merged sketch overflows the top compactor's nominal capacity.
* `ReqSketch::deserialize` now returns `InvalidData` for out-of-range or non-finite compactor `section_size_raw` values instead of overflowing section-size rounding.
* `ThetaJaccardSimilarity` and `TupleJaccardSimilarity` now return `InvalidArgument` instead of `InvalidData` when a non-empty input sketch's seed hash does not match the configured seed.
* `ThetaANotB::compute` and `TupleANotB::compute` now stamp empty results with the operator's seed hash instead of copying an unchecked seed hash from an empty left input.

## v0.6.0 (2026-10-29)

### Breaking changes

* `BloomFilter::invert` is removed; use `BloomFilter::difference` for approximate A-not-B. The result excludes items in the right filter, but hash collisions can also remove items unique to the left filter.
* `FrequentItemsSketch::is_empty` now returns `false` when the stream weight is nonzero, even if no items are retained. Use `num_active_items() == 0` to test for zero retained items.
* `ReqSketch` queries now use `datasketches::common::SearchCriteria` instead of `datasketches::req::SearchCriteria`. `SearchCriteria` no longer implements `Default`; explicitly choose `Inclusive` or `Exclusive`.
* `ReqSketch` and `req::SortedView` queries now distinguish empty sketches from invalid arguments. `rank` returns `Option<f64>`; `quantile`, `quantiles`, `cdf`, and `pmf`, where available, return `Result<Option<_>, Error>`. Handle `None` for valid queries on an empty sketch, and propagate or handle `InvalidArgument` for invalid ranks or split points, which are checked before emptiness.
* `TDigest` and `TDigestMut` rank, quantile, CDF, and PMF queries now return `Result<Option<_>, Error>`. Invalid arguments return `InvalidArgument` instead of panicking, including on empty digests. Propagate or handle the `Result` before handling `None` for an empty digest; `min_value` and `max_value` still return `Option<f64>`.
* `estimated_size` now returns an implementation-dependent estimate of memory usage. Returned values may change as implementations evolve and should not be treated as exact totals or a stable accounting contract.

### New features

* Add `HllSketch::composite_estimate` and `HllUnion::composite_estimate` to query cardinality without relying on HIP update history, matching Java's `getCompositeEstimate()`.
* `KllSketch` is now available behind the `kll` feature, with rank, quantile, PMF, and CDF queries, merging, serialization, custom ordered item types, and a `KllFloat` adapter for non-NaN floating-point values. Queries distinguish an empty sketch (`None`) from invalid arguments (`InvalidArgument`).
* Add `TDigestMut::quantiles` and `TDigest::quantiles` for querying several ranks in one centroid scan while preserving input order.
* Add `FromIterator<TDigestMut>` as an alternative to incremental `TDigestMut::merge` calls for combining owned partial sketches in a single compression pass.

### Improvements

* Serializing buffered `TDigestMut` inputs is faster when their total weight is at most `k / 2`.
* `TDigest` and `TDigestMut` `rank` queries are faster for values between centroid means; `cdf` and `pmf` queries are faster when answering many split points.
* Improve the readability of `Debug` output for HLL and CPC sketches and unions.
* `KllSketch::quantile` and `ReqSketch::quantile` are faster at ranks `0.0` and `1.0`, with query work independent of the number of retained samples.
* `BloomFilter::insert` is faster for integer and raw-byte inputs. `BloomFilter::contains_and_insert` is also faster when checking already-present integer values.
* `CountMinSketch` updates and estimates are faster for all item types, with the largest gains for integer and raw-byte inputs. Counter placement and serialized bytes are unchanged.
* `CountMinSketch::decay(1.0)` now takes constant time.
* `CpcSketch` updates are faster for integer and raw-byte inputs.
* `FrequentItemsSketch` updates are faster for integer and raw-byte keys.
* `HllSketch` updates are faster for integer and raw-byte inputs.
* `ThetaSketch` updates are faster for integer and raw-byte inputs.
* `TupleSketch` updates are faster for integer and raw-byte inputs.
* Library-wide: the crate no longer depends on `rand` and has no runtime dependencies.
* Library-wide: sketch deserializers report clearer errors for truncated input.

### Bug fixes

* `CountMinSketch::decay` and `upper_bound` now scale integer weights without intermediate floating-point rounding, including signed error bounds. Products use the exact binary value of the floating-point factor and truncate toward zero; for example, `decay(0.99)` changes a counter of `100` to `98` rather than `99`.
* `KllSketch` and `ReqSketch` quantile queries, including their sorted views, now return the exact stream minimum and maximum at ranks `0.0` and `1.0`, even after compaction or when the stream weight exceeds `2^53`.
* Empty compact Theta and Tuple sketches now serialize with a zero seed hash, matching the canonical cross-language encoding. Deserialization associates empty sketches with the supplied seed, including legacy Theta v2 images with zero or mismatched seed hashes.
* `CountMinSketch` updates now panic and merges return `InvalidArgument` if the total absolute weight would exceed the counter type's maximum. Both leave the sketch unchanged, including in release builds.
* `CountMinSketch::upper_bound` now clamps to the counter type's maximum instead of overflowing.
* `CountMinSketch` deserialization now returns `InvalidData` if the total absolute weight is negative or any counter's magnitude exceeds it.
* `FrequentItemsSketch` updates and merges now panic without changing the sketch if the total stream weight would overflow, including in release builds.
* `FrequentItemsSketch` deserialization now returns `InvalidData` if a non-empty image declares zero stream weight or the item weights sum to more than the declared stream weight.
* `ReqSketch` updates now panic and merges return `InvalidArgument` if the stream weight would exceed `u64::MAX`. Both leave the sketch unchanged, including in release builds.
* `ReqSketch::cdf` and its sorted view now preserve the rank at each split point and end at exactly `1.0`, avoiding extra rounding from accumulating PMF values.
* `TDigestMut` updates and merges now panic without changing the digest if the total weight would exceed `u64::MAX`, including in release builds.
* `TDigestMut::merge` now preserves the true minimum and maximum from both inputs, including compressed digests.
* Fix non-finite, out-of-range, or decreasing `TDigest` and `TDigestMut` query results for extreme finite values, large weights, and updated or merged deserialized digests. Single-centroid queries now honor stored extrema, and PMF buckets remain nonnegative.
* T-Digest compression reduces rounding loss in centroid means when merging very unequal weights, including opposite-sign centroids.
* `TDigest` and `TDigestMut` deserialization now returns `InvalidData` for malformed images, including unsorted centroids, values outside stored extrema, and single-sample images with distinct extrema.

## v0.5.0 (2026-09-04)

### Breaking changes

* `BloomFilter::union` and `BloomFilter::intersect` now return `Result`. Callers must handle incompatible filter configurations instead of relying on a panic.
* `CountMinSketch::merge` now returns `Result`. Callers must handle incompatible sketch configurations instead of relying on a panic.
* `CountMinSketch::{suggest_num_buckets, suggest_num_hashes}` now return `Result`. Callers must handle invalid or unsupported targets; successful suggestions are valid inputs to `CountMinSketch::new`.
* `CpcUnion::update` now returns `Result`. Callers must handle seed mismatches instead of relying on a panic.
* Remove `BloomFilterBuilder::suggest_num_bits`, `suggest_num_hashes_from_accuracy`, and `suggest_num_hashes_from_fpp`. Use `with_accuracy(...).build()` for target-based sizing or `with_size(...).build()` for an explicit precomputed configuration.
* `CpcSketch::max_serialized_bytes` now returns `Result` and reports an invalid `lg_k` instead of panicking.
* `FrequentItemsSketch::new` now rejects map sizes below the minimum of 8 instead of silently rounding them up.
* Replace `FrequentItemsSketch::epsilon_for_lg` with the fallible `epsilon_for_max_map_size`, and change `apriori_error` to accept the same maximum map size plus an unsigned stream weight. These helpers now match the constructor's units, and `max_map_size` exposes the configured value.
* Replace the `is_f32` flag on `TDigestMut::deserialize` with separate `deserialize` and `deserialize_f32` entry points, making the serialized precision explicit at the call site.
* Remove `CpcSketch::{validate, num_coupons}` and `CpcUnion::num_coupons`, which exposed internal state solely for tests. Use cardinality estimates, confidence bounds, and serialization round trips to inspect observable sketch behavior.
* Tuple sketch iterators now yield `&TupleEntry<_>` values instead of `(hash, &summary)` pairs. Use `entry.hash()` and `entry.summary()` to inspect each retained entry.
* `ThetaIntersection::to_sketch` and `TupleIntersection::to_sketch` now return `Option`. Callers must handle `None` until the intersection receives its first successful update.
* `BloomFilterBuilder`, `ThetaSketchBuilder`, `ThetaUnionBuilder`, `TupleSketchBuilder`, and `TupleUnionBuilder` now validate their configuration when `build` is called, and `build` returns `Result`. Callers must propagate or handle construction errors.
* `BloomFilterBuilder::{MIN_NUM_BITS, MAX_NUM_BITS, MIN_NUM_HASHES, MAX_NUM_HASHES}` are no longer public. Callers should pass configurations to `build` and handle `InvalidArgument` instead of prevalidating against these constants.
* Fallible sketch and operator constructors now return `Result` directly from `new` or `with_seed`. `TDigestMut` no longer provides `try_new`.

### New features

* `TDigest` can now be serialized and deserialized directly without converting through `TDigestMut` at the call site.
* Add Relative Error Quantiles (REQ) sketches behind the `req` feature, including configurable high- or low-rank accuracy, rank, quantile, PMF, and CDF queries, typed rank confidence bounds, merging, totally ordered custom item types, the `ReqFloat` adapter for non-NaN floating-point values, and C++/Java-compatible serialization.

### Performance improvements

* Speed up T-Digest workloads that deserialize and merge many Rust-generated partial states, while reducing temporary allocations and retained memory.
* Reduce CPC serialization and deserialization allocations for nontrivial sketches. Local benchmarks show faster processing for larger sketches and roughly unchanged serialization performance for small sparse sketches.

### Bug fixes

* Bloom filter accuracy construction now rejects targets that exceed the maximum serialized filter size instead of silently reducing capacity and violating the requested false-positive probability.
* T-Digest CDF and PMF queries now accept an empty split-point slice and return the single all-values bin instead of panicking.
* Bloom filter deserialization now rejects malformed images with inconsistent counts or payload lengths, while valid images with a dirty cached count are restored correctly.
* Count-Min deserialization now rejects truncated counter payloads before allocating the table declared by the image header.
* `FrequentItemsSketch` now enforces the cross-language map-size limit of `2^30` consistently. Oversized construction returns `InvalidArgument`, and malformed or oversized serialized images return `InvalidData` instead of panicking or attempting excessive allocation.
* `FrequentItemsSketch<String>` now rejects an encoded string length that exceeds the remaining input before allocating the string buffer.
* T-Digest compression now supports `k = u16::MAX` without overflowing.
* T-Digest rejects truncated serialized payloads before allocating, and updating a deserialized digest no longer allows its buffered state to grow without bound.
* Compact HLL4 images now restore all register values correctly.
* `HllSketch::lower_bound` now uses the number of non-zero registers as a floor in HLL mode, matching Java, C++, and Go and avoiding a bound below the distinct count already proven by register hits.
* `HllUnion` now keeps a single HLL-mode input's estimate stable when copying or downsampling it and keeps confidence bounds consistent across HLL4, HLL6, and HLL8 result types, matching Java and C++.
* `ThetaJaccardSimilarity` and `TupleJaccardSimilarity` now report an exact similarity of `1.0` for two non-empty sketches that share a theta and retain no entries, matching Java and C++ and agreeing with `exactly_equal` on the same pair. Such pairs, which arise from a low sampling probability, previously returned the uncertain `{0.0, 0.5, 1.0}` interval, so a sketch was not similar to itself.
* HLL, Theta, and Tuple deserializers now return `InvalidData` for malformed payload sizes and entry counts instead of risking oversized allocations or decoding failures.
* Malformed CPC images now return `InvalidData` instead of panicking.
* Seeded deserializers now return `InvalidData` rather than panicking when the caller supplies a seed whose hash is the reserved zero value.
* Fix T-Digest interpolation and tail calculations that could produce non-monotonic or out-of-range quantiles and invalid rank, CDF, or PMF values.
* Empty Theta-family and Tuple-family sketches now consistently report `theta` of `1.0`, `theta64` of `MAX_THETA`, and `is_estimation_mode` of `false`, including update sketches and unions configured with a sampling probability below `1.0`. Empty compact results now use the canonical ordered representation, so set-operation results survive serialization round trips without changing their reported state.

## v0.4.0 (2026-08-18)

### Breaking changes

* Move the `hash_value` module to `hash::value`.
* Rename `Coupon::from_hash` to `Coupon::from_value` to reflect that the method hashes the supplied value itself.
* Remove `ThetaSketch::builder`; construct `ThetaSketchBuilder` with `Default::default` instead.
* Replace the sealed `ThetaSketchView` trait with a concrete borrowed `ThetaSketchView<'a>`. Call `as_view()` when a view value is needed; Theta set operations continue to accept references to mutable and compact sketches directly.
* Change `ThetaSketch` and `CompactThetaSketch` iterators to yield `ThetaEntry` instead of raw `u64` hashes. Call `ThetaEntry::hash` to access a retained hash.
* Replace `ThetaIntersection::new(seed)` and `new_with_default_seed()` with `with_seed(seed)` and `Default::default()`, respectively. Replace `result()` and `result_with_ordered(ordered)` with `to_sketch(ordered)`.
* Make `CountMinValue` and `UnsignedCountMinValue` marker traits. Their previously exposed numeric constants and helper methods have been removed; use the corresponding primitive integer operations and conversions directly.

### New features

* Add Tuple sketches behind the `tuple` feature, including custom summary update and combination policies, serialization, compact sketches, union, intersection, A-not-B, Jaccard similarity, and exact sketch-state equality checks that ignore summary values.
* Add Theta union, A-not-B, Jaccard similarity, and exact sketch-state equality checks.
* `FrequentItemsSketch` now supports borrowed-key updates via `update_ref` and `update_with_count_ref`, allowing sketches such as `FrequentItemsSketch<String>` to update from `&str` without allocating on existing-key hits. Frequency queries also accept borrowed key forms matching `Borrow<Q>`.
* `FrequentItemsSketch` no longer requires item types to implement `Clone` for core updates, queries, and serialization. Custom `FrequentItemValue` implementations can now be non-`Clone`; APIs that return or merge owned items still require `Clone`.
* Add `estimated_size()` to `BloomFilter`, `CountMinSketch`, `CpcSketch`, `FrequentItemsSketch`, `HllSketch`, `TDigestMut`, `TDigest`, mutable and compact Theta and Tuple sketches, and the stateful `HllUnion`, `CpcUnion`, `ThetaUnion`, `ThetaIntersection`, `TupleUnion`, and `TupleIntersection` operators.

### Bug fixes

* HLL serialization now emits the compact auxiliary-map flag required for Java to read HLL4 images and matches Java and C++ coupon ordering for compact Set images.
* `FrequentItemsSketch::serialize` now writes the full 8-byte preamble for an empty sketch, matching the Java and C++ encoding. Empty sketches previously serialized to 6 bytes, which `FrequentItemsSketch::deserialize` rejected with an insufficient-data error.
* `FrequentItemsSketch` now preserves total weight and error state across serialization and merge when a purge removes every active item.
* T-Digest interpolation now keeps quantiles finite for extreme finite inputs. Deserialization rejects non-finite extrema, invalid centroid weights, and total-weight overflow as invalid data instead of allowing invalid state or panicking.
* Legacy Theta version 2 exact images with retained entries now deserialize as non-empty sketches and preserve their entries and exact estimates.
* Bloom filter deserialization now rejects inconsistent cached bit counts, preventing malformed images from hiding populated bits and violating the no-false-negative guarantee.
* `CpcSketch` and `CpcWrapper` now classify out-of-range fields in serialized images as `InvalidData` rather than `InvalidArgument`.

## v0.3.0 (2026-05-18)

### Breaking changes

* `CountMinSketch` now has a type parameter for the count type. Possible values are `u8` to `u64` and `i8` to `i64`.
* `HllUnion::get_result` is renamed to `HllUnion::to_sketch`.
* `update_f32` and `update_f64` are removed from `ThetaSketch`. Use `hash_value`'s wrapper instead.
* All sketches are now gated by a feature flag. You need to enable the feature flag to use the sketch. For example, to use `CountMinSketch`, you need to enable the `countmin` feature.

### Notable changes

* The MSRV (Minimum Supported Rust Version) is now 1.86.0.

### New features

* New module `hash_value` provides several value wrappers for matching concrete hashing strategies.
* `CountMinSketch` with unsigned values now supports `halve` and `decay` operations.
* `CpcSketch` and `CpcUnion` are now available for cardinality estimation.
* `CpcWrapper` is now available for reading estimation from a serialized CpcSketch without full deserialization.
* `FrequentItemsSketch` now supports serde for any value implement `FrequentItemValue` (builtin supports for `i64`, `u64`, and `String`).
* Expose `codec::SketchBytes`, `codec::SketchSlice`, and `FrequentItemValue` as public API.
* `hll::Coupon` is now public. You can calculate the coupon and reuse it multiple times avoiding the overhead of hashing multiple times.

## v0.2.0 (2026-01-14)

This is the initial release. It includes the following sketches:

* BloomFilter
* CountMinSketch
* FrequentItemsSketch
* HllSketch
* T-Digest
* ThetaSketch
