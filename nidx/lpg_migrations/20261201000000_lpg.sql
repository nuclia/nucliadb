CREATE TABLE lpg_graphs (
    tenant_id UUID PRIMARY KEY,
    state TEXT NOT NULL CHECK (state IN ('ready', 'deleting')),
    properties JSONB NOT NULL CHECK (jsonb_typeof(properties) = 'object')
);

CREATE TABLE lpg_shards (
    tenant_id UUID NOT NULL REFERENCES lpg_graphs ON DELETE CASCADE,
    shard_id UUID NOT NULL UNIQUE,
    PRIMARY KEY (tenant_id, shard_id)
);

CREATE TABLE lpg_nodes (
    tenant_id UUID NOT NULL REFERENCES lpg_graphs ON DELETE CASCADE,
    node_id BIGINT GENERATED ALWAYS AS IDENTITY,
    shard_id UUID NOT NULL,
    labels TEXT[] NOT NULL CHECK (cardinality(labels) > 0 AND array_position(labels, NULL) IS NULL AND '' <> ALL(labels)),
    properties JSONB NOT NULL CHECK (jsonb_typeof(properties) = 'object'),
    taxonomies TEXT[] NOT NULL,
    PRIMARY KEY (tenant_id, node_id),
    FOREIGN KEY (tenant_id, shard_id) REFERENCES lpg_shards
);
CREATE INDEX ON lpg_nodes (tenant_id, shard_id);

CREATE TABLE lpg_edges (
    tenant_id UUID NOT NULL REFERENCES lpg_graphs ON DELETE CASCADE,
    edge_id BIGINT GENERATED ALWAYS AS IDENTITY,
    shard_id UUID NOT NULL,
    labels TEXT[] NOT NULL CHECK (cardinality(labels) > 0 AND array_position(labels, NULL) IS NULL AND '' <> ALL(labels)),
    properties JSONB NOT NULL CHECK (jsonb_typeof(properties) = 'object'),
    source_node BIGINT NOT NULL,
    destination_node BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, edge_id),
    FOREIGN KEY (tenant_id, shard_id) REFERENCES lpg_shards,
    FOREIGN KEY (tenant_id, source_node) REFERENCES lpg_nodes ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, destination_node) REFERENCES lpg_nodes ON DELETE RESTRICT
);
CREATE INDEX ON lpg_edges (tenant_id, shard_id);
CREATE INDEX ON lpg_edges (tenant_id, source_node);
CREATE INDEX ON lpg_edges (tenant_id, destination_node);

-- Events outlive their graph, including its deletion and recreation.
CREATE TABLE lpg_outbox (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    shard_id UUID NOT NULL,
    tenant_id UUID NOT NULL,
    payload JSONB NOT NULL,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    attempts INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX ON lpg_outbox (tenant_id, id);
