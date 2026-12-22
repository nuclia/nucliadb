pub(crate) const INDEX_COLUMNS: &str =
    "id, shard_id, kind, name, COALESCE(configuration, 'null') AS configuration, updated_at, deleted_at";

pub(crate) const CREATE: &str = "INSERT INTO indexes (shard_id, kind, name, configuration, updated_at)
                     VALUES (?, ?, ?, ?, ?) RETURNING id";
pub(crate) const GET: &str = "SELECT {INDEX_COLUMNS} FROM indexes WHERE id = ? AND deleted_at IS NULL";
pub(crate) const GET_MANY: &str = "SELECT {INDEX_COLUMNS} FROM indexes
                     WHERE id IN (SELECT value FROM json_each(?)) AND deleted_at IS NULL";
pub(crate) const FIND: &str = "SELECT {INDEX_COLUMNS} FROM indexes
                     WHERE shard_id = ? AND kind = ? AND name = ? AND deleted_at IS NULL";
pub(crate) const FOR_SHARD: &str = "SELECT {INDEX_COLUMNS} FROM indexes WHERE shard_id = ? AND deleted_at IS NULL";
pub(crate) const FOR_SHARDS: &str = "SELECT {INDEX_COLUMNS} FROM indexes
                     WHERE shard_id IN (SELECT unhex(value) FROM json_each(?)) AND deleted_at IS NULL";
pub(crate) const UPDATED_MANY: &str = "UPDATE indexes SET updated_at = ? WHERE id IN (SELECT value FROM json_each(?))";
pub(crate) const UPDATE_CONFIG: &str = "UPDATE indexes SET configuration = ?, updated_at = ? WHERE id = ?";
pub(crate) const RECENTLY_UPDATED: &str = "SELECT {INDEX_COLUMNS} FROM indexes
                     WHERE shard_id IN (SELECT unhex(value) FROM json_each(?))
                     AND updated_at > ?
                     AND deleted_at IS NULL
                     ORDER BY updated_at";
pub(crate) const MARK_DELETE: &str = "UPDATE indexes SET deleted_at = ?, name = name || '-deleted-' || ? WHERE id = ?";
pub(crate) const DELETE: &str = "DELETE FROM indexes WHERE id = ?";
pub(crate) const MARKED_TO_DELETE: &str = "SELECT {INDEX_COLUMNS} FROM indexes WHERE deleted_at IS NOT NULL";

pub(crate) fn with_columns(query: &str) -> String {
    query.replace("{INDEX_COLUMNS}", INDEX_COLUMNS)
}
