# auto-sharder

`auto-sharder` is an early-stage, lightweight cluster manager for automatically
placing shards of stateful services. It follows Databricks Dicer's operational
shape and borrows the control-plane/data-plane separation and balancing ideas
from Google Slicer.

The current implementation contains the pure domain model, resource-provider
boundaries, Kubernetes Pod mapping, deterministic initial placement, and an
IO-free reconciliation policy for lifecycle repair, balancing, merging, and
hot-slice splitting. It has no database, consensus system, RPC framework, or
async runtime.

See [the architecture notes](docs/architecture.md) for terminology and MVP
guarantees and [the development guide](docs/development.md) for local commands.

## Quick checks

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo llvm-cov --workspace --all-targets --fail-under-lines 80
cargo build --workspace
```
