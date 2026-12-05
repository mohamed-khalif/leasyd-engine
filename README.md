# Leasyd Engine

The data engine of [Leasyd](https://github.com/mohamed-khalif/Leasyd), being rewritten in Rust on
Apache DataFusion: it takes in logs, traces, metrics and profiles (OpenTelemetry), keeps them as
Parquet on Amazon S3, and answers queries with Lambda functions that run only while a query does.

**Status: early.** The design is in [docs/DESIGN.md](docs/DESIGN.md). Milestone M0 (workspace, CI and
the table schemas, matching the current engine's files) is done; nothing runs in production.

## Layout

| Path | What |
|---|---|
| `crates/schema` | The tables and their columns, identical to the current engine's Parquet |
| `tests/fixtures` | Small Parquet files written by the current engine (synthetic demo data) |
| `docs/` | Design and decisions |

More crates arrive milestone by milestone (docs/DESIGN.md section 7).

## Develop

```sh
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo deny check          # licences, sources, known vulnerabilities
```

The toolchain is pinned in `rust-toolchain.toml`.

## Licence

No licence is granted: all rights reserved. The code is public to read, not to reuse.
