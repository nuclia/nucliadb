pub(crate) const CREATE: &str =
    "INSERT INTO merge_jobs (seq, index_id, priority, enqueued_at) VALUES (?, ?, ?, ?) RETURNING *";
pub(crate) const ADD_SEGMENTS: &str = "UPDATE segments SET merge_job_id = ?
                     WHERE id IN (SELECT value FROM json_each(?)) AND merge_job_id IS NULL";
pub(crate) const TAKE: &str = "UPDATE merge_jobs
                     SET started_at = ?, running_at = ?
                     WHERE id = (
                         SELECT id FROM merge_jobs
                         WHERE started_at IS NULL ORDER BY priority DESC, id LIMIT 1
                     )
                     RETURNING *";
pub(crate) const KEEP_ALIVE: &str = "UPDATE merge_jobs SET running_at = ? WHERE id = ?";
pub(crate) const FINISH: &str = "DELETE FROM merge_jobs WHERE id = ?";
pub(crate) const DELETE_MANY_BY_INDEX: &str = "DELETE FROM merge_jobs WHERE index_id = ?";
