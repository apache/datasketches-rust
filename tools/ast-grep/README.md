# ast-grep Architectural & Convention Rules

This directory holds executable [ast-grep](https://ast-grep.github.io/) rules distilled from `AGENTS.md` and historical refactor/fix pull requests in `apache/datasketches-rust`.

## Usage

```shell
ast-grep scan
ast-grep test --skip-snapshot-tests
```

`cargo x lint` runs `ast-grep scan` automatically alongside `clippy`, `rustfmt`, `docsrs`, `taplo`, `typos`, and `hawkeye`.

## Rule Categories

- **`rules/thetafamily-layering.yml`**: Enforces the strict unidirectional DAG inside `datasketches/src/thetafamily` (`common` <- `entry` <- `{aod, aos, theta, tuple}`) and forbids sibling leaf imports (#413, #415, #521, #524).
- **`rules/cross-sketch-isolation.yml`**: Prevents independent top-level sketch families from importing one another directly.
- **`rules/feature-isolation.yml`**: Keeps leaf sketch modules free of `#[cfg(...feature = ...)]` patches and `#[allow(dead_code)]` escape hatches (#524).
- **`rules/api-contracts.yml`**: Enforces `AGENTS.md` public API rules (no `PartialEq`/`Eq` on probabilistic types, explicit rationale on `#[must_use = "..."]`, and banned legacy method names from #348/#373/#375).
- **`rules/hygiene-and-tests.yml`**: Catches redundant workspace-allowed clippy attributes, `.unwrap().with_random_seed(...)` chains (#456), non-contract `contains_substring` assertions in `tests-integration` (#449), and redundant `pub(super)` in private modules (`AGENTS.md` Visibility).
