# NucliaDB Copilot Guidelines

## Project Overview

NucliaDB is a distributed AI-powered database that supports hybrid search (semantic + keyword), designed for indexing, searching, and managing unstructured data. It combines a Python-based API layer with a Rust-based indexing engine (NIDX).

## Architecture

### Components

NucliaDB is composed of several components that can run as separate services (distributed mode) or in a single Python process (standalone mode).

#### Reader (`nucliadb/src/nucliadb/reader/`)
- Handles all **read operations** (CRUD read side).
- Gets metadata from PostgreSQL and data from blob storage.
- Hydrates search results with full resource data.

#### Writer (`nucliadb/src/nucliadb/writer/`)
- Handles all **write/mutation operations** (CRUD write side).
- Endpoints for creating, updating, and deleting resources and fields.
- Classifying data.
- Sends messages to NATS for async processing by Ingest.

#### Search (`nucliadb/src/nucliadb/search/`)
- Holds endpoints for searching data.
- Supports **hybrid search**: combines results from both the semantic index (vector/embedding-based) and the keyword index (full-text/BM25).
- Queries the NIDX API, which coordinates search across searcher shards and returns a single consolidated response.

#### Train (`nucliadb/src/nucliadb/train/`)
- Streaming API for data augmentation.
- Allows ML/learning agents (hosted externally) to read index data to augment it.

#### Ingest (`nucliadb/src/nucliadb/ingest/`)
- Contains ORM and data persistence logic.
- Consumes messages from NATS (sent by Writer).
- Processes new resources and persists data to storage layers (PostgreSQL + blob storage).
- Sends messages to trigger indexing on NIDX.

#### NIDX (`nidx/`) — Rust
- The indexing engine, written in Rust.
- Consumes from NATS to know what to index.
- Creates index **segments** and pushes them to blob storage.
- **Mergers**: background jobs that fetch recent segments, combine/optimize them, and push optimized segments back to storage.
- **Searchers**: sub-components that download segments from storage and serve search queries. Searchers can be partitioned across different shards for horizontal scalability.
- NIDX API aggregates results from the relevant shards and returns a single response to the Search component.

### Data Flow

```
Client
  │
  ├── Read ──► Reader ──► PostgreSQL / Blob Storage
  │
  ├── Write ──► Writer ──► NATS ──► Ingest ──► PostgreSQL / Blob Storage
  │                                    │
  │                                    └──► NATS ──► NIDX Indexer ──► Blob Storage (segments)
  │                                                                        │
  │                                                    Mergers ◄───────────┘
  │                                                       │
  │                                                       └──► Blob Storage (optimized segments)
  │                                                                        │
  │                                                    Searchers ◄─────────┘
  │
  └── Search ──► Search API ──► NIDX API ──► Searchers ──► Results
```

### Deployment Modes

- **Distributed**: Each component runs as a separate service.
- **Standalone** (`nucliadb/src/nucliadb/standalone/`): All components run in a single Python process. Useful for development, testing, and small deployments.

## Technology Stack

| Layer | Technology |
|-------|-----------|
| API / Components | Python (async) |
| Indexing Engine | Rust (NIDX) |
| Metadata Storage | PostgreSQL (key-value abstraction on top) |
| Large Data Storage | Blob storage |
| Message Bus | NATS (pub/sub, async processing) |
| Hybrid Search | Semantic index (vectors) + Keyword index (full-text) |

## Storage Strategy

- Resource metadata is stored in PostgreSQL using a key-value abstraction.
- Data that exceeds a certain size threshold is stored in blob storage.
- Both are accessed through a unified ORM / Data Managers abstraction.

## Key Patterns

### ORM vs Data Managers

There are two patterns for data access in the codebase:

- **ORM** (`nucliadb/src/nucliadb/ingest/orm/`): The legacy pattern for data access and persistence. Still present in much of the codebase.
- **Data Managers** (`nucliadb/src/nucliadb/common/datamanagers/`): The **preferred, modern pattern**. New code should use Data Managers instead of the ORM.

> **Important**: When writing new code, prefer the Data Managers pattern over the ORM.

### Async Message-Driven Architecture

- Components communicate asynchronously via NATS subjects.
- Writer publishes events → Ingest and NIDX consume them.
- This decoupled architecture allows independent scaling of components.

## Repository Structure

```
nucliadb/
├── nucliadb/                  # Main Python package
│   └── src/nucliadb/
│       ├── reader/            # Reader component
│       ├── writer/            # Writer component
│       ├── search/            # Search component
│       ├── train/             # Train component
│       ├── ingest/            # Ingest component (ORM, consumers)
│       ├── standalone/        # Standalone mode (all-in-one)
│       └── common/            # Shared internal code
│           ├── datamanagers/  # Data Managers (preferred pattern)
│           ├── maindb/        # Database access layer
│           ├── cluster/       # Cluster management
│           └── ...
├── nidx/                      # Rust indexing engine
│   └── src/
│       ├── indexer.rs         # Indexing logic
│       ├── searcher.rs        # Search query execution
│       ├── scheduler.rs       # Scheduling logic
│       ├── segment_store.rs   # Segment storage
│       └── ...
├── nucliadb_models/           # Shared data models
├── nucliadb_utils/            # Shared utilities
├── nucliadb_telemetry/        # Telemetry / observability
├── nucliadb_protos/           # Protocol buffer definitions
├── nucliadb_sdk/              # SDK for interacting with NucliaDB
└── nucliadb_dataset/          # Dataset utilities
```

## Shared Libraries

- **`nucliadb_models`**: Common data models shared across all components.
- **`nucliadb_utils`**: Shared utility functions and helpers.
- **`nucliadb_telemetry`**: Telemetry and observability logic.
- **`nucliadb_protos`**: Protocol buffer definitions for inter-service communication.

## Build, Lint and Test

Python 3.13 with a `uv`-managed virtualenv at `.venv/`.

| Task | Command (from repo root) |
|------|--------------------------|
| Install dependencies | `make install` |
| Regenerate Python protos after editing `nucliadb_protos/*.proto` | `make protos` |
| Lint and type-check across all Python components (also formats files and applies Ruff fixes) | `make python-code-lint` |
| Lint only the `nucliadb` package | `make -C nucliadb lint` |
| Format + lint Rust (`cargo fmt` + `clippy`) | `make rust-code-lint` |
| Build the `nidx` Docker image used by Python tests | `make build-nidx` |
| Run a focused Python test | `.venv/bin/pytest nucliadb/tests/path/to/test_file.py::test_name` |
| Run nidx tests (needs PostgreSQL; CI uses `cargo nextest run`) | `cd nidx && DATABASE_URL=postgresql://postgres:postgres@localhost/postgres SQLX_OFFLINE=true cargo test --workspace --all-features` |

Notes:
- Python integration tests start PostgreSQL, NATS, storage and nidx in Docker. Docker must be running, and the `nidx:latest` image must exist (`make build-nidx`, or set `NIDX_IMAGE=nuclia/nidx:latest`).
- nidx tests need a reachable PostgreSQL at `DATABASE_URL`. If you change SQL queries in nidx, run `cargo sqlx prepare --all -- --tests` and commit the `.sqlx` directory.
- Always run the smallest relevant test selection first; the full suites are slow.

## Testing Conventions

- Python tests for the main package live in `nucliadb/tests/<component>/`, mostly split into `unit/` and `integration/` subfolders. Test files should mirror the module they test. See `CODE_STYLE_PYTHON.md`.
- Tests that use the deploy-mode fixtures (`nucliadb_reader`, `nucliadb_writer`, `nucliadb_search`, `nucliadb_train`, `nucliadb_train_grpc`, `nucliadb_ingest_grpc`, `nidx_utility`) must declare the modes they run in, e.g. `@pytest.mark.deploy_modes("standalone")`. Supported modes per fixture are listed in `nucliadb/tests/ndbfixtures/magic.py`.
- Tests are async (`asyncio_mode = "auto"`); write `async def test_...` without an extra asyncio marker.
- The standalone API clients mark the index dirty on writer requests and wait for nidx to sync before the next reader/search request. Do not add sleeps after API writes before searching.
- Use `tests.utils.broker_messages.BrokerMessageBuilder` and `tests.utils.inject_message` to simulate processing results.
- Prefer few, focused integration tests. Prefer local fixtures over adding new shared fixtures.

## Guidelines for Making Changes

1. **Prefer Data Managers** over ORM for new data access code.
2. **Respect component boundaries**: Reader reads, Writer writes, Search searches. Don't mix responsibilities.
3. **Async-first**: The codebase is async Python. Use `async/await` properly.
4. **NATS for communication**: Components don't call each other directly—they communicate via NATS messages.
5. **Standalone compatibility**: Changes should work in both distributed and standalone modes.
6. **Shared code goes in shared libraries**: If logic is needed across multiple components, place it in `nucliadb_models`, `nucliadb_utils`, or `nucliadb/src/nucliadb/common/`.
7. **NIDX is Rust**: Indexing engine changes are in the `nidx/` directory and written in Rust.
