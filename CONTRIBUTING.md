# Working on Leasyd Engine

- Read docs/DESIGN.md first. A change to the design goes there (or to docs/decisions/) in the same change.
- One crate, one job. Lambda binaries hold no logic. Only `storage` talks to AWS, so the rest is testable
  on a laptop.
- The Parquet columns must stay identical to the current engine's (crates/schema tests). Changing them
  is a design decision, not a refactor.
- Every change: `cargo fmt`, `cargo clippy -D warnings`, `cargo test`, `cargo deny check` all clean.
- Tests sit next to the code; anything that compares with the current engine uses files it wrote.
- Dependencies: permissive licences only (deny.toml). Never Grafana (AGPL) code.
- The repository is public: no secrets, AWS account IDs, customer names or internal URLs anywhere.
- AWS: nothing that costs money without the owner's approval; test stacks are tagged, expire by
  themselves, and are torn down and checked afterwards.
