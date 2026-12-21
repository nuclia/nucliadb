// Copyright 2021 Bosutech XXI S.L.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
use std::future::Future;

use super::{IndexId, IndexKind, MetadataDb, NidxMetadata, Segment, SegmentId, with_db};
use nidx_types::Seq;
use sqlx::{Acquire, ColumnIndex, Decode, QueryBuilder, Row, Type, types::time::PrimitiveDateTime};
use tracing::*;

#[derive(Clone)]
pub struct MergeJob {
    pub id: i64,
    pub index_id: IndexId,
    pub retries: i16,
    pub seq: Seq,
    pub enqueued_at: PrimitiveDateTime,
    pub started_at: Option<PrimitiveDateTime>,
    pub running_at: Option<PrimitiveDateTime>,
    pub priority: i32,
}

impl<'r, R: Row> sqlx::FromRow<'r, R> for MergeJob
where
    &'static str: ColumnIndex<R>,
    i64: Type<R::Database> + Decode<'r, R::Database>,
    IndexId: Type<R::Database> + Decode<'r, R::Database>,
    i16: Type<R::Database> + Decode<'r, R::Database>,
    i32: Type<R::Database> + Decode<'r, R::Database>,
    PrimitiveDateTime: Type<R::Database> + Decode<'r, R::Database>,
    Option<PrimitiveDateTime>: Type<R::Database> + Decode<'r, R::Database>,
{
    fn from_row(row: &'r R) -> sqlx::Result<Self> {
        let seq: i64 = row.try_get("seq")?;
        Ok(Self {
            id: row.try_get("id")?,
            index_id: row.try_get("index_id")?,
            retries: row.try_get("retries")?,
            seq: seq.into(),
            enqueued_at: row.try_get("enqueued_at")?,
            started_at: row.try_get("started_at")?,
            running_at: row.try_get("running_at")?,
            priority: row.try_get("priority")?,
        })
    }
}

pub struct MergeJobStateCounts {
    pub queued: i64,
    pub recently_queued: i64,
    pub running: i64,
}

type MergeableSegmentRow = (IndexId, IndexKind, Option<String>, SegmentId, i64, bool, bool);

pub struct MergeableIndexSegments {
    pub id: IndexId,
    pub kind: IndexKind,
    pub segments: Vec<(SegmentId, i64, bool)>,
}

impl MergeJob {
    pub async fn create<DB: MetadataDb>(
        meta: &NidxMetadata<DB>,
        index_id: IndexId,
        segment_ids: &[SegmentId],
        seq: Seq,
        priority: i32,
    ) -> sqlx::Result<MergeJob> {
        let mut tx = meta.transaction().await?;
        let job: MergeJob = with_db!(DB, &mut tx, |Db, conn| {
            let mut qb =
                QueryBuilder::<Db>::new("INSERT INTO merge_jobs (seq, index_id, priority, enqueued_at) VALUES (");
            qb.push_bind(i64::from(seq))
                .push(", ")
                .push_bind(index_id)
                .push(", ")
                .push_bind(priority)
                .push(", ");
            Db::push_now(&mut qb);
            qb.push(") RETURNING id, index_id, retries, seq, enqueued_at, started_at, running_at, priority");
            qb.build_query_as::<MergeJob>().fetch_one(conn).await?
        });

        if !segment_ids.is_empty() {
            let ids: Vec<i64> = segment_ids.iter().map(SegmentId::sql).collect();
            let expected = ids.len() as u64;
            let job_id = job.id;
            let affected = with_db!(DB, &mut tx, |Db, conn| {
                let mut update_qb = QueryBuilder::<Db>::new("UPDATE segments SET merge_job_id = ");
                update_qb.push_bind(job_id).push(" WHERE id");
                Db::push_in_i64(&mut update_qb, ids);
                update_qb.push(" AND merge_job_id IS NULL");
                update_qb.build().execute(conn).await?.rows_affected()
            });
            if affected != expected {
                warn!("Not all segments added to the merge job");
                tx.rollback().await?;
                return Err(sqlx::Error::RowNotFound);
            }
        }

        tx.commit().await?;
        Ok(job)
    }

    pub fn segments<'a, 'c, DB: MetadataDb>(
        &'a self,
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<Vec<Segment>>> + Send + 'a {
        Segment::in_merge_job(meta, self.id)
    }

    pub fn take<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<Option<MergeJob>>> + Send + 'a {
        async move {
            let mut conn = meta.acquire().await?;
            DB::take_merge_job(&mut *conn).await
        }
    }

    pub fn keep_alive<'a, 'c, DB: MetadataDb>(
        &'a self,
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<()>> + Send + 'a {
        async move {
            let id = self.id;
            with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new("UPDATE merge_jobs SET running_at = ");
                Db::push_now(&mut qb);
                qb.push(" WHERE id = ").push_bind(id);
                qb.build().execute(conn).await?;
                Ok(())
            })
        }
    }

    pub fn finish<'a, 'c, DB: MetadataDb>(
        &'a self,
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<()>> + Send + 'a {
        async move {
            let id = self.id;
            with_db!(DB, meta, |_Db, conn| {
                sqlx::query("DELETE FROM merge_jobs WHERE id = $1")
                    .bind(id)
                    .execute(conn)
                    .await?;
                Ok(())
            })
        }
    }

    pub fn delete_many_by_index<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        index_id: IndexId,
    ) -> impl Future<Output = sqlx::Result<()>> + Send + 'a {
        async move {
            with_db!(DB, meta, |_Db, conn| {
                sqlx::query("DELETE FROM merge_jobs WHERE index_id = $1")
                    .bind(index_id)
                    .execute(conn)
                    .await?;
                Ok(())
            })
        }
    }

    /// Re-enqueue stuck jobs that still have retries left.
    pub fn requeue_stuck<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<Vec<MergeJob>>> + Send + 'a {
        async move {
            with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new(
                    "UPDATE merge_jobs
                     SET started_at = NULL, running_at = NULL, retries = retries + 1
                     WHERE running_at < ",
                );
                Db::push_now_offset(&mut qb, -60);
                qb.push(
                    " AND retries < 4 RETURNING id, index_id, retries, seq, enqueued_at, started_at, running_at, priority",
                );
                qb.build_query_as::<MergeJob>().fetch_all(conn).await
            })
        }
    }

    /// Delete stuck jobs that have exhausted all retries.
    pub fn delete_failed<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<Vec<MergeJob>>> + Send + 'a {
        async move {
            with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new("DELETE FROM merge_jobs WHERE running_at < ");
                Db::push_now_offset(&mut qb, -60);
                qb.push(
                    " AND retries >= 4 RETURNING id, index_id, retries, seq, enqueued_at, started_at, running_at, priority",
                );
                qb.build_query_as::<MergeJob>().fetch_all(conn).await
            })
        }
    }

    pub fn state_counts<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<MergeJobStateCounts>> + Send + 'a {
        async move {
            let (queued, recently_queued, running): (i64, i64, i64) = with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new(
                    "SELECT
                         CAST(COUNT(*) FILTER (WHERE started_at IS NULL AND enqueued_at < ",
                );
                Db::push_now_offset(&mut qb, -60);
                qb.push(") AS BIGINT), CAST(COUNT(*) FILTER (WHERE started_at IS NULL AND enqueued_at > ");
                Db::push_now_offset(&mut qb, -60);
                qb.push(") AS BIGINT), CAST(COUNT(*) FILTER (WHERE started_at IS NOT NULL) AS BIGINT) FROM merge_jobs");

                qb.build_query_as().fetch_one(conn).await?
            });
            Ok(MergeJobStateCounts {
                queued,
                recently_queued,
                running,
            })
        }
    }

    /// Returns mergeable segment groups per index (split by vector metadata when `kind = 'vector'`).
    pub fn mergeable_segments<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        last_indexed_seq: Seq,
        max_deletions: i64,
    ) -> impl Future<Output = sqlx::Result<Vec<MergeableIndexSegments>>> + Send + 'a {
        async move {
            // TODO: Remove vector index split by metadata when removing tags
            let rows: Vec<MergeableSegmentRow> = with_db!(DB, meta, |_Db, conn| {
                sqlx::query_as(
                        "WITH ranked_deletions AS (
                             SELECT
                                 index_id,
                                 seq,
                                 ROW_NUMBER() OVER (PARTITION BY index_id ORDER BY seq DESC) AS rn
                             FROM deletions
                         ),
                         index_deletion_window AS (
                             SELECT
                                 index_id AS id,
                                 COALESCE(MIN(CASE WHEN rn <= $2 THEN seq END), 0) AS seq
                             FROM ranked_deletions
                             GROUP BY index_id
                             HAVING COUNT(*) > $2
                         )
                         SELECT
                             indexes.id,
                             indexes.kind,
                             CASE WHEN indexes.kind = 'vector' THEN CAST(segments.index_metadata AS TEXT) ELSE NULL END AS group_key,
                             segments.id,
                             segments.records,
                             (segments.seq < COALESCE(index_deletion_window.seq, 0)) AS force_merge,
                             (index_deletion_window.id IS NOT NULL) AS has_deletion_window
                         FROM segments
                         JOIN indexes ON segments.index_id = indexes.id
                         LEFT JOIN index_deletion_window ON segments.index_id = index_deletion_window.id
                         WHERE
                             segments.delete_at IS NULL
                             AND segments.merge_job_id IS NULL
                             AND segments.seq <= $1
                         ORDER BY
                             indexes.id,
                             group_key,
                             segments.records DESC",
                    )
                    .bind(i64::from(last_indexed_seq))
                    .bind(max_deletions)
                    .fetch_all(conn)
                    .await?
            });

            let mut groups: Vec<MergeableIndexSegments> = Vec::new();
            let mut current_key: Option<(IndexId, Option<String>)> = None;
            let mut current_has_deletion_window = false;
            let mut current_group: Option<MergeableIndexSegments> = None;

            for (index_id, kind, group_key, segment_id, records, force_merge, has_deletion_window) in rows {
                let key = (index_id, group_key);
                if current_key.as_ref() != Some(&key) {
                    if let Some(group) = current_group.take()
                        && (group.segments.len() > 1 || current_has_deletion_window)
                    {
                        groups.push(group);
                    }
                    current_key = Some(key);
                    current_has_deletion_window = has_deletion_window;
                    current_group = Some(MergeableIndexSegments {
                        id: index_id,
                        kind,
                        segments: vec![(segment_id, records, force_merge)],
                    });
                } else if let Some(group) = current_group.as_mut() {
                    group.segments.push((segment_id, records, force_merge));
                }
            }
            if let Some(group) = current_group
                && (group.segments.len() > 1 || current_has_deletion_window)
            {
                groups.push(group);
            }

            Ok(groups)
        }
    }
}

#[cfg(test)]
mod tests {
    use nidx_vector::config::{VectorConfig, VectorType};
    use tokio::task::JoinSet;
    use uuid::Uuid;

    use crate::{
        NidxMetadata,
        metadata::{Index, MergeJob, Shard},
    };

    const VECTOR_CONFIG: VectorConfig = VectorConfig::for_paragraphs(VectorType::DenseF32 { dimension: 3 });

    #[sqlx::test]
    async fn test_merge_job_priority(pool: sqlx::PgPool) -> anyhow::Result<()> {
        let meta = NidxMetadata::new_with_pool(pool).await?;
        let kbid = Uuid::new_v4();
        let shard = Shard::create(&meta.pool, kbid).await?;
        let index = Index::create(&meta.pool, shard.id, "multilingual", VECTOR_CONFIG.into()).await?;

        let job_low = MergeJob::create(&meta, index.id, &[], 1i64.into(), 1).await?;
        let job_high = MergeJob::create(&meta, index.id, &[], 1i64.into(), 5).await?;
        let job_low2 = MergeJob::create(&meta, index.id, &[], 1i64.into(), 1).await?;

        assert_eq!(MergeJob::take(&meta.pool).await?.unwrap().id, job_high.id);
        assert_eq!(MergeJob::take(&meta.pool).await?.unwrap().id, job_low.id);
        assert_eq!(MergeJob::take(&meta.pool).await?.unwrap().id, job_low2.id);
        assert!(MergeJob::take(&meta.pool).await?.is_none());

        Ok(())
    }

    #[sqlx::test]
    async fn test_merge_job_take(pool: sqlx::PgPool) -> anyhow::Result<()> {
        let meta = NidxMetadata::new_with_pool(pool).await?;
        let kbid = Uuid::new_v4();
        let shard = Shard::create(&meta.pool, kbid).await?;
        let index = Index::create(&meta.pool, shard.id, "multilingual", VECTOR_CONFIG.into()).await?;

        // If this test fails, it doesn't do so consistently, so retry a few times
        for attempt in 0..10 {
            MergeJob::create(&meta, index.id, &[], 1i64.into(), 1).await?;

            let mut tasks = JoinSet::new();
            for _ in 0..8 {
                let meta2 = meta.clone();
                tasks.spawn(async move {
                    let job = MergeJob::take(&meta2.pool).await.unwrap();
                    job.is_some()
                });
            }
            let results = tasks.join_all().await;
            let taken_jobs = results.iter().filter(|x| **x).count();
            assert_eq!(taken_jobs, 1, "Multiple jobs taken at attempt {attempt}");
        }

        Ok(())
    }
}
