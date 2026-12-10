# LPG storage and hybrid-search spike

An experimental labeled property graph (LPG) layer on nidx, with typed
properties, text/vector search, graph expansion, and shortest paths.

The **Rust `NidxLPG` gRPC service** owns storage, indexing, and graph primitives.
The Python `LPGraph` facade, JSONL loader, and Cypher example all use that
service and its record format. Each tenant has one graph; its single physical
partition is managed internally. This remains a feasibility spike, not a
production-ready graph database.

## Table of contents

- [Capabilities](#capabilities)
- [Quick start](#quick-start)
- [Generate and load sample data](#generate-and-load-sample-data)
- [Try the Cypher example](#try-the-cypher-example)
- [Python facade and demo](#python-facade-and-demo)
- [Small-graph UI](#small-graph-ui)
- [Important limitations](#important-limitations)
- [Detailed reference](#detailed-reference)

## Capabilities

The Rust service exposes:

| RPC | What it does |
| --- | --- |
| `CreateGraph` / `GetGraph` / `DeleteGraph` | Manage the single graph identified by a tenant UUID. |
| `ListGraphs` | Page through active tenant graphs and their vector configurations. |
| `LPGOperation` | Ordered mutations: upsert nodes/edges, delete records, and patch text or embeddings. |
| `BulkLoad` | Load nodes and edges with endpoint-label references, without rewriting referenced nodes. |
| `GetRecords` / `FindRecords` | Read records by key or filter by labels, properties, endpoints, and edge type. |
| `Expand` | Batched, filtered one-hop traversal with incoming, outgoing, or both directions. |
| `ShortestPath` | Unweighted bidirectional BFS, with node/edge filters and explicit work limits. |
| `SearchChunks` | Text, vector, or reciprocal-rank-fused hybrid search over node/edge text properties. |

Nodes have labels; edges have their own IDs, one type, and source/target nodes.
Parallel edges are supported. Text properties contain ordered chunks with
optional caller-supplied embeddings.

Typed `Taxonomy("/animal/mammal/lion")` properties support subtree membership
filters such as `PropertyFilter("specie", "in", value="/animal/mammal")`.
They need no shared schema, accept multiple paths, and are replaceable on upsert.
The demo includes taxonomy-filtered discovery and text/vector/hybrid search.
See [taxonomy properties](REFERENCE.md#taxonomy-properties) for examples and path rules.

## Quick start

Run commands from the repository root. You need Docker, Cargo, the nidx Rust
build prerequisites, and the workspace Python dependencies.

```sh
uv sync --group nidx
.venv/bin/python -m pytest nidx/examples/lpg/tests/test_cypher_integration.py -q
.venv/bin/python -m pytest nidx/examples/lpg/tests/test_storage.py -q
```

This is the easiest way to try the real service: the tests start disposable
PostgreSQL and real API/indexer/searcher services, populate isolated graphs,
and clean up afterward. Alternatively, set `LPG_TEST_DATABASE_URL` to a
dedicated disposable PostgreSQL database to use it instead of Docker. They
cover the seven Cypher examples and the
`Expand`/`ShortestPath` RPCs, plus the LPGraph facade's storage and search
behavior. No existing deployment is required.

For offline loader/generator tests:

```sh
.venv/bin/python -m pytest \
  nidx/examples/lpg/tests/test_load_data.py \
  nidx/examples/lpg/tests/test_generate_data.py -q
```

## Generate and load sample data

The [generator](generate_data.py) produces an inventory graph with products,
warehouses, clients, and their relationships:

```sh
.venv/bin/python -m nidx.examples.lpg.generate_data \
  --output /tmp/lpg-synthetic.jsonl
```

Generation is offline and does not overwrite existing files. Add
`--vector-dimension 384` to include random unit vectors; these test vector
mechanics, **not semantic relevance**.

To load the file, first start a configured Rust NidxLPG deployment
([service setup](REFERENCE.md#nidxlpg-record-lifecycle-rust)), then run:

```sh
.venv/bin/python -m nidx.examples.lpg.load_data \
  --address 127.0.0.1:10000 --input /tmp/lpg-synthetic.jsonl
```

Use the **API** address, not the indexer/searcher address. By default, the
loader creates a fresh tenant and graph, prints the tenant UUID, and
checks the indexer acknowledgement for each batch without waiting for search
visibility or reading records back. Keep the printed tenant UUID for queries
or rerunning with `--tenant`. Failed loads can leave partially applied data.
For resumable loading, add `--checkpoint /path/to/load.sqlite` and keep that
file; restart with the same arguments plus `--resume`. An uncertain in-flight
batch requires confirming its previous RPC has finished before adding
`--retry-uncertain`. See the reference for details and existing-load recovery.
Nodes are submitted once, before edges; later edge batches carry only endpoint
IDs and labels. Bulk writes derive resource UUIDs from client keys and check visible existing
records for immutable types. Wait for prior requests to finish before retrying;
late writes can otherwise overwrite newer data.

See [dataset options](REFERENCE.md#synthetic-jsonl-dataset) and
[loading details](REFERENCE.md#loading-jsonl-into-rust-nidxlpg) for embeddings,
batch sizing, timeouts, progress, and retry semantics.

### Benchmark sampled-chunk self-retrieval

```sh
.venv/bin/python -m nidx.examples.lpg.benchmark \
  --tenant "$TENANT_ID" \
  --case python/search-
```

Node-search cases randomly choose a sampled node and one of its property chunks.
Edge-search cases choose a `STOCKED_AT` edge from each sampled product's expansion.
Text search uses the complete chunk; vector search reuses its stored embedding;
hybrid search uses both from the same chunk. Both modes request the top 10
records of the requested kind and check that the source record/property/chunk
is returned, without filtering to the source record's ID:

| Modality | Property search | Generic search (all text properties) |
| --- | --- | --- |
| Text | `python/search-text` | `python/search-generic-text` |
| Semantic | `python/search-vector` | `python/search-generic-vector` |
| Semantic, minimum cosine 0.99 | `python/search-vector-exact` | `python/search-generic-vector-exact` |
| Hybrid | `python/search-hybrid` | `python/search-generic-hybrid` |

Edge cases use the same four modality suffixes:
`python/search-edge-{text,vector,vector-exact,hybrid}` for property search and
`python/search-edge-generic-{text,vector,vector-exact,hybrid}` for generic search.
Use `--case python/search-edge-` to run all eight edge cases, or
`--case python/search-edge-generic-` for only generic edge searches.

The original case names retain their property-search behavior. The generic
cases call `LPGraph.search` without a property restriction or record filters,
so they evaluate retrieval across all text properties of the requested kind.
Select only generic node cases with `--case python/search-generic-`, or all
node and edge cases in both modes with `--case python/search-`.
Except for the `vector-exact` cases, score thresholds
retain their defaults.

Fetching chunks and embeddings happens outside timings. Every warmup and
measurement within a case uses a different source record: nodes are sampled
without replacement, and edges belong to distinct sampled products.
Cases of each kind share samples for comparison, and `--seed` makes sampling reproducible.
The output reports the source chunk's returned rank; missing self-matches count
as failures, not successful empty results. Approximate search, common text, and
identical-vector ties can affect retrieval. Text-only runs do not require
embeddings; vector and hybrid runs require embeddings only for their selected
record kind, and `--vector-dimension` must match the graph.

Select case groups with `--case python/` or `--case cypher`, or combine
names and prefixes (for example `--case python/ cypher/lookup`). Exact names
take precedence over prefix matching, and overlapping selections run each
case only once.

Search returns up to `top_k` hits, independent of `max_records` or the total
number of matches. Hybrid ranking uses bounded candidate windows internally;
filling a window is not an error. Rebuild the searcher and API, deploying the
searcher first, and regenerate Python bindings after upgrading.

There are two search modes, both requiring `kind="node"` or `kind="edge"`:
`graph.search_property(text_property="description", kind="node", text="warehouse")`
searches one named text property, while
`graph.search(kind="node", text="warehouse", filters=[...])` searches all text
properties of records satisfying the filters. Both accept text, a vector, or
both, plus `min_score_keyword`, `min_score_semantic`, `rrf_k`, and `top_k`.
The dedicated LPG shard path queries the JSON, paragraph, and vector indexes
directly; it does not use the document/RAG shard search planner.
Migrate calls passing `text_property` to `search_property`; unqualified
node-and-edge searches are no longer supported.

For large property-filtered enumerations, use `graph.find_page(...,
page_size=100, page_token=token)` and continue with `page.next_page_token`.
The existing `graph.find(...)` still returns a sorted list bounded by
`max_records`. See the [API reference](REFERENCE.md#python-api) for pagination
and search details.

## Try the Cypher example

The [Python interpreter](cypher.py) recognizes the seven shapes in
[queries.md](queries.md): property lookup, neighborhoods, bounded traversal,
joins, relationship filtering, grouping/ranking, and shortest paths.
It is a restricted read-only subset, not a general Cypher engine.

Against a populated Rust service:

```sh
.venv/bin/python -m nidx.examples.lpg.cypher \
  --address 127.0.0.1:10000 --tenant "$TENANT_ID" \
  --query 'MATCH (p:Product {category: $category}) RETURN p' \
  --parameters '{"category":"electronics"}'
```

The interpreter finds start nodes with `FindRecords`, delegates neighborhoods,
bounded traversals and joins to batched `Expand` calls, and delegates shortest
paths to `ShortestPath`. Aggregation and edge-property filtering still run in
Python over `FindRecords`.
See [supported syntax and execution limits](REFERENCE.md#cypher-feasibility-example).

## Python facade and demo

`LPGraph` provides Python methods for record operations, JSON-shaped nested
filters, text/vector search, one-hop expansion, shortest paths, and explicit
deletion through the Rust service. `graph.expand(...)` returns
start/edge/neighbor bindings; `graph.shortest_path(...)` returns an ordered path
or `None`. It also provides node/edge convenience reads, lazy iteration,
whole-property set/unset updates, and batch/bulk write methods.
See [Python graph reads](REFERENCE.md#expansion-and-shortest-paths) for examples.
To run nidx locally, start PostgreSQL on `127.0.0.1:55432` first, then run:

```sh
./nidx/examples/lpg/run_local.sh
```

The script runs the API, indexer and searcher in the foreground. It defaults to
the `postgres` database and stores segments under `~/nidx-lpg`; override these
with `METADATA__DATABASE_URL` and `NIDX_LPG_DATA_DIR` if needed. Keep both the
database and segment directory to preserve graphs across restarts. The services
listen on all interfaces without authentication, so use only a trusted host.

In another terminal, run the demo:

```sh
.venv/bin/python -m nidx.examples.lpg.demo --address 127.0.0.1:10000
```

The demo creates an illustrative Progress organization graph and prints its
tenant UUID, property discovery, text/vector/hybrid search, expansion,
shortest paths, seven Cypher query shapes, and explicit node deletion.
reporting links and other details are illustrative; the toy vectors demonstrate
search mechanics, not semantic relevance. LPG data lives in the service, not in
a local Python directory. See the
[Python API examples](REFERENCE.md#python-api) for direct use.

## Small-graph UI

The [Streamlit / PyVis explorer](ui.py) uses the existing `LPGraph`
Python client. Install its optional UI dependencies and run from the repository
root:

```sh
uv pip install --python .venv/bin/python -r nidx/examples/lpg/requirements-ui.txt
.venv/bin/python -m streamlit run nidx/examples/lpg/ui.py --server.address 127.0.0.1
```

Open `http://127.0.0.1:8501`, enter the **API gRPC** address, click
**List / refresh graphs**, and select a tenant. **More graphs** fetches another
page of 100 tenants. You can still enter a tenant UUID manually.
Click **Load / refresh graph** to visualize the selection.
`LPG_ADDRESS` and `LPG_TENANT` can prefill the connection fields. The viewer
detects the existing vector configuration.
Use only trusted services and keep the UI bound to localhost; it has no authentication.

- **Create a graph** creates an empty tenant graph via `LPGraph.create`.
  Supply a UUID or leave it blank to generate one. Choose the vector dimension
  (default 3; even text-only graphs require a vector index). The new UUID is
  filled into the manual load field. Refresh the list to discover it.
  Same tenant/configuration creation is idempotent; conflicting configuration
  fails. If creation/readiness times out, the error includes the candidate UUID:
  refresh the list before retrying, since creation may have succeeded.
  The UI does not delete graphs.
- After loading a graph, open **Create nodes and edges**. Nodes require an ID
  and a nonempty JSON label array; edges require their own ID, source/target node
  IDs, and one edge type (edges do not have node labels). Pick endpoints from
  the loaded view or type an existing ID. Existing record IDs are rejected
  instead of replaced. Coordinate writers externally: this existence check is
  not an atomic create-if-absent operation.
- Both creation forms accept JSON objects:
  - **Properties:** `{"name":"Alice","active":true,"age":42,"tags":["demo"],"notes":null}`.
    Scalar values and string lists are supported.
  - **Taxonomy properties:** `{"discipline":["/engineering/search","/teams/platform"]}`.
    A single path string also works; keys must not overlap ordinary properties.
  - **Text chunks:** `{"bio":["First chunk","Second chunk"]}`.
  - **Vectors:** `{"bio":[[1,0,0],[0,1,0]]}` for a 3-dimensional graph.
    Keys must name text properties and each supplied property needs one vector
    per chunk. The client checks dimensions, finite numbers, and nonzero cosine
    vectors. Embeddings are optional and are not generated by the UI.
  Forms write only to the loaded tenant, wait for record visibility through
  the client, and refresh the topology. Failed refreshes warn that the view
  is stale. On write timeouts, refresh and check the record ID before retrying:
  the mutation may have applied. Creation is available even for empty graphs.
- Directed, draggable topology with node colors by label set, edge type labels,
  hover details, and a record inspector. Parallel edges and self-loops are retained.
- Separate node/edge filters for types, ID/text, and dynamically discovered
  properties (including text chunks). Multiple selected types match **any** type;
  the other filters combine with **AND**.
- Property operators: case-insensitive **contains**, typed JSON **equals**,
  and **exists** (including null). Dates appear as ISO strings and taxonomy
  properties as path arrays. Equality values must be JSON, including quotes for strings.
- **Nodes and edges**, **Nodes only**, or **Edges and endpoints**. Node filters
  remove nonmatching nodes and their incident edges; edge filters do not remove
  isolated nodes in the default view.

This is intentionally a bounded demo viewer, not a large-graph query tool:
it reads an initial page of up to 500 records **per kind**, plus any missing
endpoints of loaded edges (at most 1,500 nodes and 500 edges in total).
It warns when pages are truncated or endpoints are unavailable. Filters run
locally on this view, so an empty result does not imply no database matches.
Property discovery covers the loaded records, requires no schema, and is
updated on refresh. Reads are not a transactional snapshot; recent writes may
not yet be visible. Visualization assets are embedded, with no CDN required.

Offline viewer tests (after installing the UI dependencies):

```sh
.venv/bin/python -m pytest nidx/examples/lpg/tests/test_ui.py -q
```

Real-service record creation tests (use the same disposable service setup as
the storage tests above):

```sh
.venv/bin/python -m pytest nidx/examples/lpg/tests/test_ui_integration.py -q
```

Listing requires the updated API with `ListGraphs`. Rebuild/restart the Rust
API and regenerate Python bindings after upgrading:

```sh
uv pip install --python .venv/bin/python --reinstall-package nidx-protos ./nidx/nidx_protos
```

## Important limitations

- **Trusted/internal use only:** the Rust API adds no authentication or authorization.
- **Coordinate writers externally:** use one Rust API writer instance per graph.
- **No snapshots or graph transactions:** concurrent writes can change query
  results, ordered batches are not atomic, and timeouts do not imply rollback.
- **Asynchronous visibility:** Rust mutations return after indexer acknowledgement,
  without visibility polling or indexed visibility tokens. Wait for the needed
  state before dependent writes; this also applies to operations in one batch.
- **Internal identity:** resource UUIDs are deterministically derived from the
  graph and client node/edge key; clients use their own IDs.
- **Client-managed retries:** mutations have no persisted journal or automatic
  replay. Retry failed/uncertain operations before dependent writes.
- **Bounded execution:** candidate, traversal, and response limits fail explicitly
  instead of silently returning incomplete results.
- **Limited Python facade:** `LPGraph` supports scalar, native `datetime`, and
  string-list properties, but not stored ranges. `PropertyFilter` supports
  scalar equality, string-list membership, and inclusive numeric/date ranges;
  JSON expressions add nested logic, labels, endpoint predicates, taxonomy
  subtree checks, and strict ordered comparisons;
  there is no general multi-hop traversal API.

## Detailed reference

Full examples, exact limits, configuration, and caveats are in
[REFERENCE.md](REFERENCE.md):

- [Rust record lifecycle and deployment](REFERENCE.md#nidxlpg-record-lifecycle-rust)
- [Expand](REFERENCE.md#batched-one-hop-expansion) and [shortest paths](REFERENCE.md#shortest-paths)
- [Cypher syntax and client-side execution](REFERENCE.md#cypher-feasibility-example)
- [JSONL loading](REFERENCE.md#loading-jsonl-into-rust-nidxlpg) and [stateless bulk semantics](REFERENCE.md#stateless-bulk-loading)
- [Public datasets and benchmark alternatives](REFERENCE.md#public-graph-datasets-and-benchmark-alternatives)
- [Python API](REFERENCE.md#python-api), [text/vector search](REFERENCE.md#text-and-vector-search), and [incremental embeddings](REFERENCE.md#adding-chunks-and-embeddings-later)
- [Storage mapping](REFERENCE.md#mapping-to-nidx), [test coverage](REFERENCE.md#verified-by-integration-tests), and [production gaps](REFERENCE.md#python-facade-and-production-gaps)
