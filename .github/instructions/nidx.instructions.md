---
applyTo: "nidx/**"
---

# nidx (Rust) conventions

Follow `CODE_STYLE_RUST.md` at the repository root. Key points:

- Use generics, macros and long iterator chains only when necessary. A plain `for` loop is preferred when error handling is involved.
- Use descriptive names and explanatory variables. Avoid shadowing.
- Prefer early returns over nested `else` branches.
- Avoid hidden contracts: encode preconditions in types (e.g. `Option`/`Result`) or check them inside the function. Express invariants with `debug_assert!`.
- Async code must not block for more than ~500µs; offload blocking work with `tokio::task::spawn_blocking`.
- Do not change `Cargo.lock` unless a dependency update is intended; call out dependency updates explicitly in the PR.
- Testing private functions and property tests (proptest) are encouraged.

## Crate layout

- `nidx`: indexer, scheduler, merger, searcher, API and segment management.
- `nidx_text`, `nidx_paragraph`, `nidx_relation`, `nidx_vector`, `nidx_json`: index-specific code with no networking. They interact only with the `nidx` crate.
- `nidx_types`: shared types. `nidx_tantivy`: shared tantivy helpers. `nidx_protos`: API protobufs (needs `protoc`). `nidx_binding`: Python binding. `nidx_tests`: test utilities.

## Validation

- Format and lint: `make rust-code-lint` (from repo root).
- Tests need PostgreSQL: `cd nidx && DATABASE_URL=postgresql://postgres:postgres@localhost/postgres SQLX_OFFLINE=true cargo test --workspace --all-features`. CI uses `cargo nextest run` with the same flags (`cargo install cargo-nextest`). Narrow with `-p <crate>` or a test name filter when possible.
- When changing SQL queries, run `cargo sqlx prepare --all -- --tests` and commit the `.sqlx` directory.
- Python integration tests using the nidx service require the `nidx:latest` Docker image; rebuild it with `make build-nidx` after Rust changes. Default standalone integration tests use `nidx_binding` instead; rebuild/reinstall the binding before running them after Rust changes.
