CREATE TABLE segment_clones (
    segment_id BIGINT PRIMARY KEY REFERENCES segments(id) ON DELETE CASCADE,
    storage_id BIGINT NOT NULL
);

CREATE INDEX segment_clones_storage_id_idx ON segment_clones (storage_id);
