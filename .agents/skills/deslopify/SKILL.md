---
name: deslopify
description: Review a DataSketches Rust sketch family, shared implementation, or pull request for unnecessary complexity. Use for a read-only simplification survey or to implement findings a maintainer selects.
---

# Deslopify

## Survey

Start with a read-only survey of the requested revision. For a pull request, review the diff from its merge base to its head. For an open-ended survey, choose one sketch family or shared operation on upstream `main`. Trace a public operation through its implementation, callers, and tests. Check the history behind a surprising branch or format variant before proposing its removal.

Look for state that can be derived, buffers that callers could reuse, or wrappers that make callers repeat the same decisions. Ask what would break if the code were removed or inlined. Use the [repository guide](../../../AGENTS.md) to identify the contracts the simpler version must preserve.

- **Sketch behavior.** Identify what stays exact across representation changes. A quantile sketch can retain its exact total weight and extrema even when its ranks become estimates. For a merge shortcut, verify that empty operands still undergo compatibility checks and that a rejected merge leaves the receiver unchanged. Prefer tests of these guarantees and the documented error bounds over assertions about private buffers or the exact samples a randomized sketch retained.
- **Cross-language compatibility.** A Rust round trip can hide matching encoder and decoder mistakes. Use `cargo x prepare-testdata` and the [serialization tests](../../../tests-integration/tests/serde_tests) to check reads against pinned TCK snapshots. Verify that peers can read Rust output with a peer reader or, for a canonical format, a byte fixture produced by a peer. For sketches that hash inputs, check seeds and input encoding separately. Before removing a decoder guard, derive the reachable sizes from validated fields and account for lengths the input still controls.
- **Independent features.** Before sharing code between families, identify the invariant their callers share. Check whether the proposed helper couples two opt-in features or adds a trait bound to a public method. `cargo x check` builds each family in isolation.
- **Streaming costs.** Trace allocations, copies, and sorts through the affected public operation. For many small groups, account for bytes retained per sketch. For hot-path or layout changes, compare repeated release runs on the baseline and candidate with identical inputs, timing boundaries, and fixed rounds. Choose a workload that reflects the caller, including reuse after `reset` or merges of uneven sizes where applicable. Follow the [benchmark guide](../../../benchmarks/AGENTS.md).

Report the inspected commit and scope in the conversation. Rank findings by concrete maintenance or runtime cost. For each, cite the file and symbol, describe the simpler alternative, and identify a test, bound, or workload that would distinguish a correct change. Flag correctness defects separately and label unmeasured effects. An empty survey is a valid result.

## Implement selected findings

When a maintainer selects a finding, implement it within the agreed scope and run the applicable repository checks. Extend existing coverage when a plausible observable regression would otherwise pass.
