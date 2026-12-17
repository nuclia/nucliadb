# nidx: NucliaDB index

This is the search index component of NucliaDB. It doesn't store the documents itself: it only manages
the indexes needed in order to perform fast searches on them.

Each index is divided into smaller segments that end up stored in object store (S3, GCS, etc.). This allows us to
support fast indexing of documents (create and upload segments) while a background process merges multiple segments
into bigger ones to allow searches to be faster (since they have to hit all segments). The metadata about these
segments is stored in a PostgreSQL database.

## Components

The index is divided in various components that can be deployed and scaled separately:

- **indexer**: Takes documents (received from a NATS consumer), indexing them and uploading the segments.
- **scheduler**: Periodically scans the database to look for segments needing to be merged and schedules jobs.
- **worker**: Executes the merge jobs: download the segments, merge them and upload them again.
- **searcher**: Continually syncs a set of indexes (downloads them to disk) and provides search over them.
- **api**: Provides the gRPC API to manage indexes, provide stats, search...
- **lpg-writer**: Provides tenant-scoped graph, node and edge CRUD over gRPC and delivers committed changes to the indexer.

### LPG ingestion (V0)

Run `nidx lpg-writer` with `LPG_WRITER__DATABASE_URL` pointing to a **separate PostgreSQL database**
and `LPG_WRITER__API_URL` pointing to nidx API (for example `http://nidx-api:10000`). The writer applies
[its own schema](./lpg_migrations/20261201000000_lpg.sql) and listens on port `10004`. It does not need
direct access to nidx metadata or segment storage. Use one indexing transport:

- **Local:** `LPG_WRITER__INDEXER_URL=http://localhost:10002` points to a gRPC-mode indexer. The
  writer's outbox worker calls `IndexLpg` synchronously; it removes the message after the segment
  and its metadata are published.
- **Distributed:** `LPG_WRITER__NATS_SERVER` points to JetStream. Set `INDEXER__LPG_JETSTREAM_ENABLED=true`
  on the NATS-mode indexer. Provision the file-backed `nidx-lpg` stream on `nidx.lpg.mutation` with
  `WorkQueue` retention, `DiscardNew`, and no message expiry. All indexer replicas share the
  `nidx-lpg` durable pull consumer with `DeliverAll`, explicit ACKs, `MaxAckPending=1`, unlimited
  redelivery, and the same subject filter. Set NATS `max_payload` and any stream `max_msg_size`
  limit to at least 4 MiB. The writer removes an outbox message after JetStream confirms it;
  the indexer acknowledges only after projecting it. A failed projection blocks later LPG
  messages until it can be retried successfully.

These gRPC endpoints are intended for trusted internal clients; V0 does not implement authorization.

The [writer API](./nidx_protos/lpg.proto) identifies a graph by tenant UUID. Nodes and edges receive
database-generated integer IDs (gaps are normal). Labels and endpoints are fixed at creation; node
taxonomy paths such as `/geography/europe` and JSON object properties can be replaced. Delete incident
edges before deleting a node. Deleting the graph removes its contents.

Graph create and delete call the regular nidx API `NewShard` and `DeleteShard` RPCs; they do not use the
outbox. `NewShard` with the `lpg` feature adds the `nodes` and `edges` indexes to a regular shard; the writer
passes a placeholder 768-dimension vectorset because nidx shards require one. If shard creation fails, the
graph is not created. If a deletion fails, the graph stays fenced from writes; retry `DeleteGraph`.

A successful node or edge write means PostgreSQL committed, not that indexing has finished. The
transaction also inserts an outbox message. The writer sends the oldest pending message per tenant,
backs off on failure, and removes it only after acknowledgement. If delivery stalls, inspect
`lpg_outbox` (`tenant_id`, `attempts`, `next_attempt_at`) and the writer logs; do not skip messages to
unblock later writes. Repeated deliveries are safe. V0 creates one shard per graph at creation and assigns all
new nodes and edges to it. Updates and deletes target the shard recorded in PostgreSQL for each node or edge,
whether or not it has been indexed yet. The schema allows edges to reference nodes on other shards of the same
graph. Each shard has two LPG Tantivy indexes, `nodes` and `edges`. Automatic shard allocation and rebalancing
are out of scope, as are search, Cypher, bulk ingestion and embeddings.

## Organization

The code is divided into a set of crates:

- **nidx**: The main crate, contains all the code common to all indexes, including all components listed above.
- **Index crates** (nidx_text, nidx_paragraph, nidx_relation, nidx_vector): Specific code for each kind of index.
- **nidx_types**: Common types shared by `nidx` and the index crates.
- **nidx_protos**: Protobuf definitions for the API with the rest of the system.

The consequence of this is that the index crates are very focused on working with a particular index and don't do any
networking or interfacting other than with the nidx crate. The `nidx` crate takes charge of all segment management,
including storing all the files needed/generated by the index crates.

## Development

This is a cargo workspace and can use cargo for building & running as usual. Two notable dependencies are needed for
development:
- For compiling `nidx_protos` we need a protobuf compiler (`protoc`).
- We do compile-time checking of SQL queries with sqlx. We commit `.sqlx` to the repository which avoids doing this
  normally but, if changing the queries, you'll need to run `cargo sqlx prepare
  --all -- --tests` and commit the `.sqlx` dir, which
  contains a cached version of the information needed for compile-time checking. See the sqlx
  [docs](https://github.com/launchbadge/sqlx/blob/main/sqlx-cli/README.md#enable-building-in-offline-mode-with-query)
  for more information about offline mode.
