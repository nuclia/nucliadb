---
applyTo: "**/*.py"
---

# Python conventions

Follow `CODE_STYLE_PYTHON.md` at the repository root. Key points:

- Type all functions and variables; code must pass `mypy`.
- From the repository root, run `make python-code-lint` to format, lint, and type-check all Python components. For a check limited to the main `nucliadb` package, use `make -C nucliadb lint`.
- Use descriptive, even long, names and explanatory variables. Avoid reusing a variable name for a different value in the same function.
- Prefer early returns over nested `else` branches.
- Async code must not block the event loop for more than ~500µs; offload blocking work with `asyncio.get_running_loop().run_in_executor(None, blocking_function)`.
- New data access code should use Data Managers (`nucliadb/src/nucliadb/common/datamanagers/`), not the legacy ORM.
- Respect component boundaries: reader reads, writer writes, search searches, ingest persists. Components communicate through NATS, not direct calls.
- Changes must work in both standalone and distributed deployments.
- Public API models live in `nucliadb_models`; protobuf definitions live in `nucliadb_protos` (run `make protos` after changing `.proto` files).

## Tests

- Prefer fast unit tests without IO; keep integration tests few and focused.
- Prefer local fixtures in the test file over new shared fixtures. Repeating setup is fine when it keeps a test readable.
- A bug-fix test may be narrowly fitted to the bug; link the issue in a comment.
- Validate with the smallest selection: `.venv/bin/pytest nucliadb/tests/path/to/test_file.py::test_name`.
