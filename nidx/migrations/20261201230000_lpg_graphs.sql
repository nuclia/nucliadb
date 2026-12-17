CREATE TABLE lpg_graphs (
    tenant_id UUID PRIMARY KEY,
    shard_id UUID NOT NULL UNIQUE REFERENCES shards(id) ON DELETE CASCADE,
    configuration BYTEA NOT NULL
);
