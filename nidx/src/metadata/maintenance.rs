use std::time::Duration;

use nidx_types::Seq;
use sqlx::types::time::PrimitiveDateTime;
use uuid::Uuid;

#[cfg(feature = "sqlite")]
use super::now;
#[cfg(feature = "sqlite")]
use super::sqlite;
use super::{Exec, Index, IndexId, IndexKind, IntoExec, MergeJob, Pool, SegmentId};

#[cfg(feature = "sqlite")]
type SqliteMergeableRow = (IndexId, IndexKind, sqlx::types::Json<Vec<(i64, i64, i64)>>);

pub async fn retry_stuck_merge_jobs(pool: &Pool) -> sqlx::Result<(Vec<MergeJob>, Vec<MergeJob>)> {
    match pool.into_exec() {
        Exec::Pg(mut e) => {
            let retry_jobs = sqlx::query_as!(
                MergeJob,
                "UPDATE merge_jobs
         SET started_at = NULL, running_at = NULL, retries = retries + 1
         WHERE running_at < NOW() - INTERVAL '1 minute' AND retries < 4 RETURNING *"
            )
            .fetch_all(e.reborrow())
            .await?;
            let failed_jobs = sqlx::query_as!(
                MergeJob,
                "DELETE FROM merge_jobs
         WHERE running_at < NOW() - INTERVAL '1 minute' AND retries >= 4 RETURNING *"
            )
            .fetch_all(e)
            .await?;
            Ok((retry_jobs, failed_jobs))
        }
        #[cfg(feature = "sqlite")]
        Exec::Sqlite(mut e) => {
            let stuck_since = now() - Duration::from_secs(60);
            let retry_jobs = sqlx::query_as(sqlite::maintenance::RETRY_STUCK_MERGE_JOBS)
                .bind(stuck_since)
                .fetch_all(e.reborrow())
                .await?;
            let failed_jobs = sqlx::query_as(sqlite::maintenance::DELETE_STUCK_MERGE_JOBS)
                .bind(stuck_since)
                .fetch_all(e)
                .await?;
            Ok((retry_jobs, failed_jobs))
        }
    }
}

pub async fn purge_deletions(pool: &Pool, oldest_pending_seq: i64) -> sqlx::Result<()> {
    match pool.into_exec() {
        Exec::Pg(mut e) => {
            sqlx::query!(
                "WITH oldest_segments AS (
            SELECT index_id, MIN(seq) AS seq FROM segments
            WHERE delete_at IS NULL
            GROUP BY index_id
        )
        DELETE FROM deletions USING oldest_segments
        WHERE deletions.index_id = oldest_segments.index_id
        AND deletions.seq <= oldest_segments.seq
        AND deletions.seq <= $1",
                oldest_pending_seq
            )
            .execute(e.reborrow())
            .await?;
            sqlx::query!(
                "WITH indexes_to_delete AS (
             SELECT indexes.id
             FROM indexes
             WHERE indexes.deleted_at IS NOT NULL
         )
         DELETE FROM deletions USING indexes_to_delete
         WHERE deletions.index_id = indexes_to_delete.id"
            )
            .execute(e)
            .await?;
        }
        #[cfg(feature = "sqlite")]
        Exec::Sqlite(mut e) => {
            sqlx::query(sqlite::maintenance::PURGE_DELETIONS_FOR_SEGMENTS)
                .bind(oldest_pending_seq)
                .execute(e.reborrow())
                .await?;
            sqlx::query(sqlite::maintenance::PURGE_DELETIONS_FOR_INDEXES)
                .execute(e)
                .await?;
        }
    }
    Ok(())
}

pub async fn purge_deleted_indexes(pool: &Pool) -> sqlx::Result<()> {
    match pool.into_exec() {
        Exec::Pg(e) => {
            sqlx::query!(
                "DELETE FROM indexes
         WHERE (
             deleted_at IS NOT NULL
             AND NOT EXISTS(SELECT 1 FROM segments WHERE index_id = indexes.id)
             AND NOT EXISTS(SELECT 1 FROM deletions where index_id = indexes.id)
         )"
            )
            .execute(e)
            .await?;
        }
        #[cfg(feature = "sqlite")]
        Exec::Sqlite(e) => {
            sqlx::query(sqlite::maintenance::PURGE_DELETED_INDEXES)
                .execute(e)
                .await?;
        }
    }
    Ok(())
}

pub async fn purge_deleted_shards(pool: &Pool) -> sqlx::Result<()> {
    match pool.into_exec() {
        Exec::Pg(e) => {
            sqlx::query!(
                "DELETE FROM shards
         WHERE (
             deleted_at IS NOT NULL
             AND NOT EXISTS(SELECT 1 FROM indexes WHERE shard_id = shards.id)
         )"
            )
            .execute(e)
            .await?;
        }
        #[cfg(feature = "sqlite")]
        Exec::Sqlite(e) => {
            sqlx::query(sqlite::maintenance::PURGE_DELETED_SHARDS)
                .execute(e)
                .await?;
        }
    }
    Ok(())
}

pub async fn merge_job_counts(pool: &Pool) -> sqlx::Result<(i64, i64, i64)> {
    match pool.into_exec() {
        Exec::Pg(e) => {
            let states = sqlx::query!(
                r#"
        SELECT
        COUNT(*) FILTER (WHERE started_at IS NULL AND enqueued_at < NOW() - INTERVAL '1 minute') AS "queued!",
        COUNT(*) FILTER (WHERE started_at IS NULL AND enqueued_at > NOW() - INTERVAL '1 minute') AS "recently_queued!",
        COUNT(*) FILTER (WHERE started_at IS NOT NULL) AS "running!"
        FROM merge_jobs;
        "#
            )
            .fetch_one(e)
            .await?;
            Ok((states.queued, states.recently_queued, states.running))
        }
        #[cfg(feature = "sqlite")]
        Exec::Sqlite(e) => {
            let stale_before = now() - Duration::from_secs(60);
            Ok(sqlx::query_as(sqlite::maintenance::MERGE_JOB_COUNTS)
                .bind(stale_before)
                .bind(stale_before)
                .fetch_one(e)
                .await?)
        }
    }
}

#[derive(Debug)]
pub struct KbStorage {
    pub kbid: Uuid,
    pub fields: i64,
    pub paragraphs: i64,
    pub bytes: i64,
    pub last_update: PrimitiveDateTime,
}

pub async fn kb_storage_since(pool: &Pool, since: PrimitiveDateTime) -> sqlx::Result<Vec<KbStorage>> {
    match pool.into_exec() {
        Exec::Pg(e) => Ok(sqlx::query!(
            r#"
        SELECT
            shards.kbid,
            SUM(records) FILTER (WHERE kind = 'text')::bigint AS "fields!",
            SUM(records) FILTER (WHERE kind = 'paragraph')::bigint AS "paragraphs!",
            SUM(size_bytes)::bigint AS "bytes!",
            MAX(updated_at) AS "last_update!"
        FROM segments
        JOIN indexes ON segments.index_id = indexes.id
        JOIN shards ON indexes.shard_id = shards.id
        WHERE shards.id IN (SELECT shard_id FROM indexes WHERE updated_at > $1)
        GROUP BY shards.kbid;"#,
            since
        )
        .fetch_all(e)
        .await?
        .into_iter()
        .map(|r| KbStorage {
            kbid: r.kbid,
            fields: r.fields,
            paragraphs: r.paragraphs,
            bytes: r.bytes,
            last_update: r.last_update,
        })
        .collect()),
        #[cfg(feature = "sqlite")]
        Exec::Sqlite(e) => {
            let rows: Vec<(Uuid, i64, i64, i64, PrimitiveDateTime)> =
                sqlx::query_as(sqlite::maintenance::KB_STORAGE_SINCE)
                    .bind(since)
                    .fetch_all(e)
                    .await?;
            Ok(rows
                .into_iter()
                .map(|(kbid, fields, paragraphs, bytes, last_update)| KbStorage {
                    kbid,
                    fields,
                    paragraphs,
                    bytes,
                    last_update,
                })
                .collect())
        }
    }
}

pub async fn sync_delay(
    pool: &Pool,
    shards: &[Uuid],
    last_updated_at: PrimitiveDateTime,
    failed_indexes: &[IndexId],
) -> sqlx::Result<Option<Duration>> {
    match pool.into_exec() {
        Exec::Pg(e) => {
            let ids = failed_indexes.iter().map(IndexId::sql).collect::<Vec<_>>();
            let delay = sqlx::query_scalar!(
                "SELECT NOW() - MIN(updated_at) FROM indexes WHERE ((shard_id = ANY($1) AND updated_at > $2) OR id = ANY($3)) AND deleted_at IS NULL",
                shards,
                last_updated_at,
                &ids
            )
            .fetch_one(e)
            .await?;
            Ok(delay.map(|interval| {
                let micros = interval.days as u64 * 24 * 3600 * 1_000_000 + interval.microseconds as u64;
                Duration::from_micros(micros)
            }))
        }
        #[cfg(feature = "sqlite")]
        Exec::Sqlite(e) => {
            let ids = failed_indexes.iter().map(IndexId::sql).collect::<Vec<_>>();
            let oldest: Option<PrimitiveDateTime> = sqlx::query_scalar(sqlite::maintenance::SYNC_DELAY)
                .bind(super::json_uuids(shards))
                .bind(last_updated_at)
                .bind(super::json_ids(ids))
                .fetch_one(e)
                .await?;
            Ok(oldest.map(|oldest| {
                let now = sqlx::types::time::OffsetDateTime::now_utc();
                let now = PrimitiveDateTime::new(now.date(), now.time());
                (now - oldest).try_into().unwrap_or(Duration::ZERO)
            }))
        }
    }
}

pub async fn indexes_for_prewarm(exec: impl IntoExec<'_>, shard_ids: &[Uuid]) -> sqlx::Result<Vec<Index>> {
    match exec.into_exec() {
        Exec::Pg(e) => {
            sqlx::query_as!(
                Index,
                r#"SELECT indexes.id, shard_id, kind as "kind: IndexKind", name, configuration, updated_at, indexes.deleted_at
               FROM indexes
               JOIN shards ON indexes.shard_id = shards.id
               WHERE shard_id = ANY($1) AND indexes.kind = $2
               FOR UPDATE
            "#,
                &shard_ids,
                IndexKind::Vector as IndexKind
            )
            .fetch_all(e)
            .await
        }
        #[cfg(feature = "sqlite")]
        Exec::Sqlite(e) => {
            sqlx::query_as(&sqlite::maintenance::with_index_columns(
                sqlite::maintenance::INDEXES_FOR_PREWARM,
            ))
            .bind(super::json_uuids(shard_ids))
            .bind(IndexKind::Vector)
            .fetch_all(e)
            .await
        }
    }
}

pub async fn mergeable_segments(
    pool: &Pool,
    last_indexed_seq: nidx_types::Seq,
    max_deletions: usize,
) -> sqlx::Result<Vec<(IndexId, IndexKind, Vec<(SegmentId, i64, bool)>)>> {
    match pool.into_exec() {
        Exec::Pg(e) => {
            let indexes = sqlx::query!(
                r#"
                -- For each index, gather the seq number before which we want to force deletion of segments
                -- e.g: gather the seq of the 100th newest deletion, and force merge all segments older than that
                WITH index_deletion_window AS (
                    SELECT
                        id,
                        COALESCE(
                            (
                                -- Biggest seq excluding the N most recent
                                SELECT MIN(seq) FROM (
                                    SELECT seq FROM deletions WHERE index_id = indexes.id ORDER BY seq DESC LIMIT $2)
                                    AS new_deletions
                                ),
                            0
                        ) AS seq
                    FROM indexes
                    JOIN deletions ON index_id = indexes.id
                    GROUP BY indexes.id
                    HAVING COUNT(*) > $2
                )
                -- For each index, a list of mergeable segments with amount of records and deletions
                SELECT
                    indexes.id AS "id: IndexId",
                    indexes.kind AS "kind: IndexKind",
                    array_agg(
                        -- segment_id, records, force_merge (has more than N deletions)
                        (segments.id, records, segments.seq < COALESCE(index_deletion_window.seq, 0))
                        ORDER BY records DESC
                    ) AS "segments!: Vec<(SegmentId, i64, bool)>"
                FROM segments
                JOIN indexes ON segments.index_id = indexes.id
                LEFT JOIN index_deletion_window ON segments.index_id = index_deletion_window.id
                WHERE
                    delete_at IS NULL AND merge_job_id IS NULL
                    AND segments.seq <= $1
                GROUP BY
                    indexes.id,
                    indexes.kind,
                    -- Only merge vector segments with same tags
                    CASE WHEN kind = 'vector' THEN index_metadata::text ELSE NULL END,
                    index_deletion_window.id
                -- Only return indexes with more than one segment or with many deletions
                HAVING COUNT(segments) > 1 OR index_deletion_window.id IS NOT NULL
            "#,
                i64::from(last_indexed_seq),
                max_deletions as i64
            )
            .fetch_all(e)
            .await?;
            Ok(indexes.into_iter().map(|i| (i.id, i.kind, i.segments)).collect())
        }

        #[cfg(feature = "sqlite")]
        Exec::Sqlite(e) => {
            let rows: Vec<SqliteMergeableRow> = sqlx::query_as(sqlite::maintenance::MERGEABLE_SEGMENTS)
                .bind(i64::from(last_indexed_seq))
                .bind(max_deletions as i64)
                .fetch_all(e)
                .await?;
            Ok(rows
                .into_iter()
                .map(|(id, kind, sqlx::types::Json(segments))| {
                    let segments = segments
                        .into_iter()
                        .map(|(sid, records, forced)| (SegmentId::from(sid), records, forced != 0))
                        .collect();
                    (id, kind, segments)
                })
                .collect())
        }
    }
}

#[derive(Clone)]
pub struct SeqMetadata {
    pub seq: Seq,
    pub segment_ids: Vec<SegmentId>,
    pub deleted_keys: Vec<String>,
}

#[derive(Clone)]
pub struct Operations(pub Vec<SeqMetadata>);

#[cfg(feature = "sqlite")]
type SqliteOperationRow = (i64, sqlx::types::Json<Vec<i64>>, sqlx::types::Json<Vec<String>>);

impl Operations {
    pub async fn load_for_index(meta: impl IntoExec<'_>, index_id: &IndexId) -> anyhow::Result<Self> {
        let loaded = match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_as!(
                    SeqMetadata,
                    r#"WITH ready_segments AS (
                SELECT index_id, seq, array_agg(id) AS segment_ids
                    FROM segments
                    WHERE delete_at IS NULL
                    GROUP BY index_id, seq
                )
                SELECT
                COALESCE(ready_segments.seq, deletions.seq) AS "seq!",
                COALESCE(segment_ids, '{}') AS "segment_ids!: Vec<SegmentId>",
                COALESCE(deletions.keys, '{}') AS "deleted_keys!"
                FROM ready_segments
                NATURAL FULL OUTER JOIN deletions
                WHERE index_id = $1
                ORDER BY seq;"#,
                    index_id as &IndexId
                )
                .fetch_all(e)
                .await?
            }
            #[cfg(feature = "sqlite")]
            Exec::Sqlite(e) => {
                let rows: Vec<SqliteOperationRow> = sqlx::query_as(sqlite::maintenance::OPERATIONS_FOR_INDEX)
                    .bind(index_id)
                    .bind(index_id)
                    .fetch_all(e)
                    .await?;
                rows.into_iter()
                    .map(
                        |(seq, sqlx::types::Json(segment_ids), sqlx::types::Json(deleted_keys))| SeqMetadata {
                            seq: seq.into(),
                            segment_ids: segment_ids.into_iter().map(SegmentId::from).collect(),
                            deleted_keys,
                        },
                    )
                    .collect()
            }
        };
        Ok(Operations(loaded))
    }

    pub fn segments(&self) -> impl Iterator<Item = SegmentId> + '_ {
        self.0
            .iter()
            .flat_map(|operation| operation.segment_ids.iter().copied())
    }
}
