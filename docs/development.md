# Development Guide

## Toolchain

Rust edition 2024 is required; the workspace declares Rust 1.85 as its minimum.
The toolchain is intentionally not pinned yet: stable Rust is sufficient and a
pin would add maintenance before release/CI reproducibility requires it. No
`.cargo/config.toml` is needed because the canonical commands are short and
portable.

Install the coverage tool once:

```sh
cargo install cargo-llvm-cov --locked
```

Run the required checks:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo llvm-cov --workspace --all-targets --fail-under-lines 80
cargo build --workspace
```

CI also verifies the declared minimum supported Rust version:

```sh
rustup toolchain install 1.85.0 --profile minimal
cargo +1.85.0 check --workspace --locked
```

For a local report:

```sh
cargo llvm-cov --workspace --all-targets --html --open
```

CI enforces at least 80% workspace line coverage and uploads an LCOV report.
There are currently no coverage exclusions. Generated code, demo-only code, or
mechanical transport glue may be excluded later only with a written reason.
Coverage is a floor: placement also requires invariant, property, boundary, and
scenario tests.

## Test layout

- Pure unit tests live beside their modules.
- Crate integration and scenario tests live under each crate's `tests/`.
- Assignment/placement scenarios live under `auto-sharder-core/tests/`.
- Policy scenarios cover lifecycle repair, replica bounds, churn budgets,
  capacity-aware balancing, cold merges, hot splits, and hot-key isolation.
- Membership/load simulations live under `auto-sharder-sim/tests/`.
- Property tests generate partitions and placement inputs to check invariants.
- Provider policy tests use `FakeResourceProvider`; Kubernetes mapping tests use
  a fake `KubernetesPodSource`.

Fixtures must be deterministic. Behavior tests should cover empty and small
clusters, resource loss/drain, capacity differences, stable reconciliation,
replica constraints, and keyspace boundaries.

## Local Kubernetes

Install Docker and [`kind`](https://kind.sigs.k8s.io/), then run:

```sh
./hack/kind-up.sh
./hack/kind-down.sh
```

The scripts create and delete only the `auto-sharder` development cluster and
are safe to repeat. The demo remains intentionally small as later runtime and
transport phases fill in the actual workloads.
