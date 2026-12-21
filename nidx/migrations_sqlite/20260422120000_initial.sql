CREATE TABLE shards (
    id BLOB NOT NULL PRIMARY KEY,
    kbid BLOB NOT NULL,
    deleted_at TEXT DEFAULT NULL
);

CREATE TABLE indexes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    shard_id BLOB NOT NULL REFERENCES shards(id),
    kind TEXT NOT NULL CHECK (
        kind IN (
            'text',
            'paragraph',
            'vector',
            'relation',
            'vector_relation_node',
            'vector_relation_edge',
            'json'
        )
    ),
    name TEXT NOT NULL,
    configuration TEXT,
    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now') || '.0'),
    deleted_at TEXT DEFAULT NULL,
    UNIQUE (shard_id, kind, name)
);

CREATE TABLE merge_jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    index_id INTEGER NOT NULL REFERENCES indexes(id),
    retries INTEGER NOT NULL DEFAULT 0,
    seq INTEGER NOT NULL,
    enqueued_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now') || '.0'),
    started_at TEXT,
    running_at TEXT,
    priority INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE segments (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    index_id INTEGER NOT NULL REFERENCES indexes(id),
    seq INTEGER NOT NULL,
    records INTEGER NOT NULL CHECK (records > 0),
    size_bytes INTEGER,
    merge_job_id INTEGER REFERENCES merge_jobs(id) ON DELETE SET NULL,
    index_metadata TEXT NOT NULL,
    delete_at TEXT DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now', '+5 minutes') || '.0'),
    CHECK (delete_at IS NOT NULL OR size_bytes IS NOT NULL)
);

CREATE TABLE deletions (
    index_id INTEGER NOT NULL REFERENCES indexes(id),
    seq INTEGER NOT NULL,
    keys TEXT NOT NULL,
    PRIMARY KEY (index_id, seq)
);

CREATE TABLE index_requests (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    received_at TEXT DEFAULT (strftime('%Y-%m-%d %H:%M:%S', 'now') || '.0')
);

-- Indexes for FKs
CREATE INDEX idx_indexes_shard_id ON indexes(shard_id);
CREATE INDEX idx_segments_index_id ON segments(index_id);
CREATE INDEX idx_segments_merge_job_id ON segments(merge_job_id);

-- For deciding which indexes to sync
CREATE INDEX idx_indexes_updated_at ON indexes(updated_at);

-- For taking jobs from the queue
CREATE INDEX idx_merge_jobs_priority ON merge_jobs(priority);

-- For purge jobs
CREATE INDEX idx_indexes_deleted_at ON indexes(deleted_at);
CREATE INDEX idx_segments_delete_at ON segments(delete_at);
