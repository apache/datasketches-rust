# Benchmarks

Benchmarks live in the standalone `benchmarks` crate, grouped by `<sketch>/<workload>.rs` (for example `benchmarks/cpc/serde.rs`). Register scenarios with [harness.rs](harness.rs) using names such as `cpc::serde::serialize/200`: `Runner::case` for a single workload, `Runner::compare` for DataSketches alternatives, and `Runner::compare_peers` for external library comparisons (always listing DataSketches first). Keep scenario-specific assumptions documented beside the benchmark code.

## Running

```shell
cargo x bench                                         # run all benchmarks
cargo x bench --no-run                                # compile only
cargo x bench -- --list                               # list scenarios
cargo x bench -- --test                               # one-round smoke check (run in CI)
cargo x bench -- cpc::serde --repeat 5 --raw          # filter by substring(s)
cargo x bench -- xor:: --peers-only --repeat 5 --raw  # external peer comparisons only
cargo x bench -- 'kll::query::quantile/0.5' --exact --rounds 100000
```

All supplied filters must match as substrings; `--exact` requires a full name match, and unmatched filters fail. Use `--baseline-only` to run only the first implementation of each matching scenario, or `-- --help` for all runner flags.

## Workloads and Reporting

- Size each scenario's fixed round count to roughly 300 ms on a reference revision (see [Benchmark In Milliseconds](https://matklad.github.io/2026/10/05/benchmark-milliseconds.html)), and preserve the same inputs, timing boundaries, and round counts across comparisons. If a workload definition changes, rerun both sides under the new definition.
- Each repetition times the full workload (fixture setup, execution, validation, and cleanup) and reports integer-millisecond median and `min..max` over five repetitions by default; comparison groups interleave implementations and rotate execution order.
- When reporting benchmark results in pull requests, include the measured revisions, hardware/toolchain environment, exact commands, and full ranges (`--raw`).
