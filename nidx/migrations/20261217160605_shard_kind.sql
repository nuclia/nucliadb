-- Add a shard kind to differenciate between nucliadb (RAG) and graph (LPG) shards

CREATE TYPE shard_kind AS enum ('ndb', 'lpg');

ALTER TABLE shards ADD COLUMN kind shard_kind NOT NULL DEFAULT 'ndb';
