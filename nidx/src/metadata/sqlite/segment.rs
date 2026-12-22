pub(crate) const CREATE: &str = "INSERT INTO segments (index_id, seq, records, index_metadata, delete_at)
                     VALUES (?, ?, ?, ?, ?) RETURNING *";
pub(crate) const MARK_READY: &str = "UPDATE segments SET delete_at = NULL, size_bytes = ? WHERE id = ?";
pub(crate) const MARK_DELETE_BY_INDEX: &str = "UPDATE segments SET delete_at = ? WHERE index_id = ?";
pub(crate) const MARKED_AS_DELETED: &str = "SELECT segments.id
                     FROM segments
                     LEFT JOIN indexes ON segments.index_id = indexes.id
                     WHERE segments.delete_at < ? OR indexes.deleted_at IS NOT NULL";
pub(crate) const MARK_MANY_FOR_DELETION: &str =
    "UPDATE segments SET delete_at = ? WHERE id IN (SELECT value FROM json_each(?))";
pub(crate) const DELETE_MANY: &str = "DELETE FROM segments WHERE id IN (SELECT value FROM json_each(?))";
pub(crate) const SELECT_MANY: &str = "SELECT * FROM segments WHERE id IN (SELECT value FROM json_each(?))";
pub(crate) const IN_INDEX: &str = "SELECT * FROM segments WHERE index_id = ? AND delete_at IS NULL";
pub(crate) const IN_INDEXES: &str =
    "SELECT * FROM segments WHERE index_id IN (SELECT value FROM json_each(?)) AND delete_at IS NULL";
pub(crate) const IN_MERGE_JOB: &str = "SELECT * FROM segments WHERE merge_job_id = ? ORDER BY seq ASC";
