# ArrayOfStrings Reference Fixtures

Small C++ compatibility fixtures for `ArrayOfStrings` (`aos` feature) deserialization, generated
by the upstream DataSketches C++ reference implementation.

## Upstream Revision

- C++: `github.com/apache/datasketches-cpp` via `apache/datasketches-tck` revision
  `9cafcd8` (newer than the pinned `78c63c3` used for `java_generated_files` and
  `go_generated_files`, which do not yet include C++ ArrayOfStrings snapshots). The TCK pin in
  `xtask/src/prepare_testdata.rs` is intentionally not upgraded; these six fixtures are committed
  directly and validated against the matching Java snapshots in `java_generated_files`.

## Fixture Selection

Each fixture mirrors the corresponding `aos_*_java.sk` snapshot by (hash, summary) mapping:

| File                       | Inputs                                                                 |
| -------------------------- | ---------------------------------------------------------------------- |
| `aos_1_n0_cpp.sk`          | Empty sketch; canonical 8-byte compact Tuple image.                    |
| `aos_1_n10_cpp.sk`         | 10 single-string summaries keyed by single-element multi-string keys.  |
| `aos_3_n10_cpp.sk`         | 10 three-string summaries keyed by single-element multi-string keys.   |
| `aos_multikey_n10_cpp.sk`  | 10 single-string summaries keyed by two-element multi-string keys.     |
| `aos_unicode_cpp.sk`       | Supplementary-plane keys and summaries.                                |
| `aos_empty_strings_cpp.sk` | Empty-string keys and empty-string summary values.                     |
