ALTER TYPE index_kind ADD VALUE 'lpg';

-- Retain deleted shard IDs to fence delayed index messages and shard RPC retries.
CREATE TABLE lpg_projection_watermarks (
    shard_id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL,
    event_id BIGINT NOT NULL DEFAULT 0,
    deleted BOOLEAN NOT NULL DEFAULT FALSE
);
