pub(crate) const RETRY_STUCK_MERGE_JOBS: &str = "UPDATE merge_jobs
                 SET started_at = NULL, running_at = NULL, retries = retries + 1
                 WHERE running_at < ? AND retries < 4 RETURNING *";
pub(crate) const DELETE_STUCK_MERGE_JOBS: &str =
    "DELETE FROM merge_jobs WHERE running_at < ? AND retries >= 4 RETURNING *";
pub(crate) const PURGE_DELETIONS_FOR_SEGMENTS: &str = "DELETE FROM deletions
                 WHERE seq <= ?
                 AND seq <= (
                     SELECT MIN(seq) FROM segments
                     WHERE segments.index_id = deletions.index_id AND delete_at IS NULL
                 )";
pub(crate) const PURGE_DELETIONS_FOR_INDEXES: &str =
    "DELETE FROM deletions WHERE index_id IN (SELECT id FROM indexes WHERE deleted_at IS NOT NULL)";
pub(crate) const PURGE_DELETED_INDEXES: &str = "DELETE FROM indexes
                 WHERE deleted_at IS NOT NULL
                 AND NOT EXISTS(SELECT 1 FROM segments WHERE index_id = indexes.id)
                 AND NOT EXISTS(SELECT 1 FROM deletions WHERE index_id = indexes.id)";
pub(crate) const PURGE_DELETED_SHARDS: &str = "DELETE FROM shards
                 WHERE deleted_at IS NOT NULL
                 AND NOT EXISTS(SELECT 1 FROM indexes WHERE shard_id = shards.id)";
pub(crate) const MERGE_JOB_COUNTS: &str = "SELECT
                    COUNT(*) FILTER (WHERE started_at IS NULL AND enqueued_at < ?),
                    COUNT(*) FILTER (WHERE started_at IS NULL AND enqueued_at > ?),
                    COUNT(*) FILTER (WHERE started_at IS NOT NULL)
                 FROM merge_jobs";
pub(crate) const KB_STORAGE_SINCE: &str = "SELECT
                     shards.kbid,
                     CAST(COALESCE(SUM(records) FILTER (WHERE kind = 'text'), 0) AS INTEGER),
                     CAST(COALESCE(SUM(records) FILTER (WHERE kind = 'paragraph'), 0) AS INTEGER),
                     CAST(COALESCE(SUM(size_bytes), 0) AS INTEGER),
                     MAX(updated_at)
                 FROM segments
                 JOIN indexes ON segments.index_id = indexes.id
                 JOIN shards ON indexes.shard_id = shards.id
                 WHERE shards.id IN (SELECT shard_id FROM indexes WHERE updated_at > ?)
                 GROUP BY shards.kbid";
pub(crate) const SYNC_DELAY: &str = "SELECT MIN(updated_at) FROM indexes
                 WHERE ((shard_id IN (SELECT unhex(value) FROM json_each(?)) AND updated_at > ?)
                        OR id IN (SELECT value FROM json_each(?)))
                 AND deleted_at IS NULL";
pub(crate) const INDEXES_FOR_PREWARM: &str =
    "SELECT {INDEX_COLUMNS} FROM indexes WHERE shard_id IN (SELECT unhex(value) FROM json_each(?)) AND kind = ?";
pub(crate) const MERGEABLE_SEGMENTS: &str = "WITH index_deletion_window AS (
                     SELECT id,
                         CASE WHEN ?2 > 0 THEN (
                             SELECT seq FROM deletions WHERE index_id = indexes.id
                             ORDER BY seq DESC LIMIT 1 OFFSET ?2 - 1
                         ) ELSE 0 END AS seq
                     FROM indexes
                     JOIN deletions ON index_id = indexes.id
                     GROUP BY indexes.id
                     HAVING COUNT(*) > ?2
                 )
                 SELECT indexes.id, indexes.kind,
                     json_group_array(
                         json_array(segments.id, records, segments.seq < COALESCE(index_deletion_window.seq, 0))
                         ORDER BY records DESC
                     )
                 FROM segments
                 JOIN indexes ON segments.index_id = indexes.id
                 LEFT JOIN index_deletion_window ON segments.index_id = index_deletion_window.id
                 WHERE delete_at IS NULL AND merge_job_id IS NULL AND segments.seq <= ?1
                 GROUP BY indexes.id, indexes.kind,
                     CASE WHEN kind = 'vector' THEN index_metadata ELSE NULL END,
                     index_deletion_window.id
                 HAVING COUNT(segments.id) > 1 OR index_deletion_window.id IS NOT NULL";
pub(crate) const OPERATIONS_FOR_INDEX: &str = "WITH ready_segments AS (
                         SELECT seq, json_group_array(id) AS segment_ids
                         FROM segments
                         WHERE index_id = ? AND delete_at IS NULL
                         GROUP BY seq
                     ),
                     index_deletions AS (
                         SELECT seq, keys FROM deletions WHERE index_id = ?
                     )
                     SELECT
                         COALESCE(ready_segments.seq, index_deletions.seq) AS seq,
                         COALESCE(ready_segments.segment_ids, '[]'),
                         COALESCE(index_deletions.keys, '[]')
                     FROM ready_segments
                     FULL OUTER JOIN index_deletions ON ready_segments.seq = index_deletions.seq
                     ORDER BY seq";

pub(crate) fn with_index_columns(query: &str) -> String {
    query.replace("{INDEX_COLUMNS}", super::index::INDEX_COLUMNS)
}
