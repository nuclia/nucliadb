pub(crate) const CREATE: &str = "INSERT INTO shards (id, kbid) VALUES (?, ?) RETURNING *";
pub(crate) const GET: &str = "SELECT * FROM shards WHERE id = ? AND deleted_at IS NULL";
pub(crate) const EXIST_MANY: &str =
    "SELECT id FROM shards WHERE id IN (SELECT unhex(value) FROM json_each(?)) AND deleted_at IS NULL";
pub(crate) const MARK_DELETE: &str = "UPDATE shards SET deleted_at = ? WHERE id = ?";
pub(crate) const INDEXES: &str = "SELECT {INDEX_COLUMNS} FROM indexes WHERE shard_id = ?";
pub(crate) const STATS: &str =
    "SELECT kind, CAST(COALESCE(SUM(records), 0) AS INTEGER), CAST(COALESCE(SUM(size_bytes), 0) AS INTEGER)
                     FROM indexes
                     JOIN segments ON index_id = indexes.id
                     WHERE shard_id = ?
                     AND indexes.deleted_at IS NULL
                     AND segments.delete_at IS NULL
                     GROUP BY kind";
pub(crate) const LIST_IDS: &str = "SELECT id FROM shards WHERE deleted_at IS NULL";
