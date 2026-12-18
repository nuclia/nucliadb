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

use std::collections::HashMap;

use crate::{
    NidxMetadata,
    metadata::{Exec, IndexId, IndexKind, IntoExec, MergeJob, PgExec, SegmentId, SqliteExec},
    settings::MergeSettings,
};
use nidx_types::Seq;
use sqlx::types::Json;

/// Mergeable segments of an index: (segment_id, records, force_merge)
type MergeableSegments = (IndexId, IndexKind, Vec<(SegmentId, i64, bool)>);
/// SQLite row: (index_id, kind, JSON array of [segment_id, records, older_than_deletion_window])
type SqliteMergeableRow = (IndexId, IndexKind, Json<Vec<(i64, i64, i64)>>);

use super::{log_merge, vector_merge};

pub struct MergeScheduler {
    merge_settings: MergeSettings,
}

impl MergeScheduler {
    pub fn from_settings(merge_settings: MergeSettings) -> Self {
        Self { merge_settings }
    }

    /// Enqueue merge jobs for segments older than `last_indexed_seq` that aren't
    /// already scheduled for merge or marked to delete.
    ///
    /// Merging involves creation of a single segment from multiple ones, combining
    /// their data and applying deletions. Merge jobs are executed in parallel (in
    /// multiple workers) and while other segments are being indexed. This restricts
    /// us to only merge segments whose sequences are less than the smaller sequence
    /// being indexed.
    ///
    /// As an example, if sequences 100 and 102 are indexed but 101 is still being
    /// indexed, we can only merge segments with sequence <= 100. Otherwise, if we
    /// merge 100 and 102 (generating a new 102 segment) and segment 101 included
    /// deletions for 100, we'll never apply them and we'll end in an inconsistent
    /// state.
    pub async fn schedule_merges(&self, meta: &NidxMetadata, last_indexed_seq: Seq) -> anyhow::Result<()> {
        let indexes = self.mergeable_segments(meta, last_indexed_seq).await?;

        for (index_id, index_kind, segments) in indexes {
            let segment_info: HashMap<_, _> = segments.iter().map(|(id, rec, f)| (*id, (*rec, *f))).collect();
            let merges = match index_kind {
                IndexKind::Text | IndexKind::Paragraph | IndexKind::Relation | IndexKind::Json => {
                    log_merge::plan_merges(&self.merge_settings.log, segments)
                }
                IndexKind::Vector | IndexKind::VectorRelationNode | IndexKind::VectorRelationEdge => {
                    vector_merge::plan_merges(&self.merge_settings.vector, segments)
                }
            };

            for m in merges {
                let (records, forced) = m.iter().fold((0, false), |(records, forced), sid| {
                    let segment = segment_info.get(sid).unwrap();
                    (records + segment.0, forced || segment.1)
                });
                let priority = calculate_priority(m.len(), records, forced);
                MergeJob::create(meta, index_id, &m, last_indexed_seq, priority).await?;
            }
        }

        Ok(())
    }

    async fn mergeable_segments(
        &self,
        meta: &NidxMetadata,
        last_indexed_seq: Seq,
    ) -> sqlx::Result<Vec<MergeableSegments>> {
        match meta.pool.into_exec() {
            Exec::Pg(e) => self.mergeable_segments_pg(e, last_indexed_seq).await,
            Exec::Sqlite(e) => self.mergeable_segments_sqlite(e, last_indexed_seq).await,
        }
    }

    async fn mergeable_segments_sqlite(
        &self,
        e: SqliteExec<'_>,
        last_indexed_seq: Seq,
    ) -> sqlx::Result<Vec<MergeableSegments>> {
        // Same as the PostgreSQL query in `mergeable_segments_pg`. The N-th most recent deletion is found with OFFSET,
        // since SQLite does not support correlated subqueries in FROM
        let rows: Vec<SqliteMergeableRow> = sqlx::query_as(
            "WITH index_deletion_window AS (
                 SELECT
                     id,
                     CASE WHEN ?2 > 0 THEN (
                         SELECT seq FROM deletions WHERE index_id = indexes.id ORDER BY seq DESC LIMIT 1 OFFSET ?2 - 1
                     ) ELSE 0 END AS seq
                 FROM indexes
                 JOIN deletions ON index_id = indexes.id
                 GROUP BY indexes.id
                 HAVING COUNT(*) > ?2
             )
             SELECT
                 indexes.id,
                 indexes.kind,
                 json_group_array(
                     json_array(segments.id, records, segments.seq < COALESCE(index_deletion_window.seq, 0))
                     ORDER BY records DESC
                 )
             FROM segments
             JOIN indexes ON segments.index_id = indexes.id
             LEFT JOIN index_deletion_window ON segments.index_id = index_deletion_window.id
             WHERE
                 delete_at IS NULL AND merge_job_id IS NULL
                 AND segments.seq <= ?1
             GROUP BY
                 indexes.id,
                 indexes.kind,
                 CASE WHEN kind = 'vector' THEN index_metadata ELSE NULL END,
                 index_deletion_window.id
             HAVING COUNT(segments.id) > 1 OR index_deletion_window.id IS NOT NULL",
        )
        .bind(i64::from(last_indexed_seq))
        .bind(self.merge_settings.max_deletions as i64)
        .fetch_all(e)
        .await?;

        Ok(rows
            .into_iter()
            .map(|(id, kind, Json(segments))| {
                let segments = segments
                    .into_iter()
                    .map(|(sid, records, forced)| (SegmentId::from(sid), records, forced != 0))
                    .collect();
                (id, kind, segments)
            })
            .collect())
    }

    async fn mergeable_segments_pg(
        &self,
        e: PgExec<'_>,
        last_indexed_seq: Seq,
    ) -> sqlx::Result<Vec<MergeableSegments>> {
        // TODO: Remove vector index split by metadata when removing tags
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
            self.merge_settings.max_deletions as i64
        )
        .fetch_all(e)
        .await?;

        Ok(indexes.into_iter().map(|i| (i.id, i.kind, i.segments)).collect())
    }
}

/// Calculate a priority for the job. We want higher priority when:
/// - Merging many segments
/// - Merging small segments (will take short time)
/// - Merging because of deletions
fn calculate_priority(segments: usize, records: i64, forced: bool) -> i32 {
    let forced_score = if forced { 5 } else { 0 };
    segments as i32 + forced_score - records as i32 / 10_000
}

#[cfg(test)]
mod tests {
    use super::*;

    mod merge_scheduling {

        use crate::{db_test, metadata::Pool};

        use macro_rules_attribute::apply;

        use std::collections::{HashMap, HashSet};

        use nidx_types::Seq;
        use nidx_vector::config::{VectorConfig, VectorType};
        use serde_json::json;
        use uuid::Uuid;

        use super::*;

        use crate::{
            metadata::{Deletion, Index, IndexConfig, IndexId, NidxMetadata, Segment, Shard},
            settings::LogMergeSettings,
        };

        const VECTOR_CONFIG: VectorConfig = VectorConfig::for_paragraphs(VectorType::DenseF32 { dimension: 3 });

        fn merge_scheduler() -> MergeScheduler {
            MergeScheduler::from_settings(MergeSettings {
                log: LogMergeSettings {
                    min_number_of_segments: 3,
                    ..Default::default()
                },
                ..Default::default()
            })
        }

        #[apply(db_test!)]
        async fn test_schedule_merges_for_shard_with_single_index(pool: Pool) -> anyhow::Result<()> {
            let meta = NidxMetadata::new_with_pool(pool).await?;
            let kbid = Uuid::new_v4();
            let shard = Shard::create(&meta.pool, kbid).await?;
            let index = Index::create(&meta.pool, shard.id, "multilingual", VECTOR_CONFIG.into()).await?;
            let mut seq: i64 = 0;

            for _ in 0..10 {
                let segment =
                    Segment::create(&meta.pool, index.id, Seq::from(seq), 50, serde_json::Value::Null).await?;
                segment.mark_ready(&meta.pool, 1000).await?;
                seq += 1;
            }

            let last_seq = Seq::from(seq - 1);

            // creation of shards/indexes/segments don't trigger any merge job
            assert!(MergeJob::take(&meta.pool).await?.is_none());

            merge_scheduler().schedule_merges(&meta, last_seq).await?;

            // one job has been scheduled for the index
            let jobs = get_all_merge_jobs(&meta).await?;
            assert_eq!(jobs.len(), 1);
            assert_eq!(jobs[0].index_id, index.id);
            assert_eq!(jobs[0].seq, last_seq);

            for segment in index.segments(&meta.pool).await? {
                assert!(segment.merge_job_id.is_some());
                assert_eq!(segment.merge_job_id.unwrap(), jobs[0].id);
            }

            Ok(())
        }

        #[apply(db_test!)]
        async fn test_schedule_merges_for_shard_with_multiple_indexes(pool: Pool) -> anyhow::Result<()> {
            let meta = NidxMetadata::new_with_pool(pool).await?;
            let kbid = Uuid::new_v4();
            let shard = Shard::create(&meta.pool, kbid).await?;

            let indexes = vec![
                Index::create(&meta.pool, shard.id, "multilingual", VECTOR_CONFIG.into()).await?,
                Index::create(&meta.pool, shard.id, "english", VECTOR_CONFIG.into()).await?,
                Index::create(&meta.pool, shard.id, "fulltext", IndexConfig::new_text()).await?,
                Index::create(&meta.pool, shard.id, "keyword", IndexConfig::new_paragraph()).await?,
                Index::create(&meta.pool, shard.id, "relation", IndexConfig::new_relation()).await?,
            ];
            let mut seq: i64 = 0;

            for _ in 0..10 {
                for index in &indexes {
                    let segment =
                        Segment::create(&meta.pool, index.id, Seq::from(seq), 50, serde_json::Value::Null).await?;
                    segment.mark_ready(&meta.pool, 1000).await?;
                    seq += 1;
                }
            }

            merge_scheduler().schedule_merges(&meta, Seq::from(seq)).await?;

            // scheduled a job per index
            let jobs = get_all_merge_jobs(&meta).await?;
            assert_eq!(jobs.len(), indexes.len());
            assert_eq!(
                indexes.iter().map(|i| i.id).collect::<HashSet<_>>(),
                jobs.iter().map(|j| j.index_id).collect::<HashSet<_>>(),
            );

            for job in &jobs {
                assert_eq!(job.seq, Seq::from(seq));
            }

            // validate segments are marked with merge job id
            let jobs_by_index: HashMap<IndexId, _> = jobs.iter().map(|job| (job.index_id, job)).collect();
            for index in &indexes {
                let (_, merge_job) = jobs_by_index.get_key_value(&index.id).unwrap();

                let segments = index.segments(&meta.pool).await?;
                assert_eq!(segments.len(), 10);

                for segment in &segments {
                    assert!(segment.merge_job_id.is_some());
                    assert_eq!(segment.merge_job_id.unwrap(), merge_job.id);
                }
            }

            Ok(())
        }

        async fn ongoing_indexing_scenario(pool: Pool) -> anyhow::Result<NidxMetadata> {
            let meta = NidxMetadata::new_with_pool(pool).await?;
            let kbid = Uuid::new_v4();
            let shard = Shard::create(&meta.pool, kbid).await?;
            let index = Index::create(&meta.pool, shard.id, "multilingual", VECTOR_CONFIG.into()).await?;

            for seq in [95, 98, 99, 100, 102i64] {
                let segment =
                    Segment::create(&meta.pool, index.id, Seq::from(seq), 50, serde_json::Value::Null).await?;
                segment.mark_ready(&meta.pool, 1000).await?;
            }

            // 101 is still indexing
            Segment::create(&meta.pool, index.id, Seq::from(101i64), 50, serde_json::Value::Null).await?;

            Ok(meta)
        }

        #[apply(db_test!)]
        async fn scheduling_with_smaller_than_existing_sequences(pool: Pool) -> anyhow::Result<()> {
            let meta = ongoing_indexing_scenario(pool).await?;

            merge_scheduler().schedule_merges(&meta, Seq::from(50i64)).await?;
            let jobs = get_all_merge_jobs(&meta).await?;
            assert!(jobs.is_empty());

            Ok(())
        }

        #[apply(db_test!)]
        async fn scheduling_with_ack_floor(pool: Pool) -> anyhow::Result<()> {
            let meta = ongoing_indexing_scenario(pool).await?;
            let ack_floor = Seq::from(100i64);

            merge_scheduler().schedule_merges(&meta, ack_floor).await?;
            let jobs = get_all_merge_jobs(&meta).await?;
            assert_eq!(jobs.len(), 1);

            let index = Index::get(&meta.pool, jobs[0].index_id).await?;
            let segments = index.segments(&meta.pool).await?;

            let mut segment_sequences = HashSet::new();
            for segment in &segments {
                if segment.seq <= ack_floor {
                    // should be scheduled to merge
                    assert!(segment.merge_job_id.is_some());
                    assert_eq!(segment.merge_job_id.unwrap(), jobs[0].id);
                    segment_sequences.insert(segment.seq);
                } else {
                    assert!(segment.merge_job_id.is_none());
                }
            }
            let expected = [95, 98, 99, 100i64].into_iter().map(Seq::from).collect();
            assert_eq!(segment_sequences, expected);

            Ok(())
        }

        #[apply(db_test!)]
        async fn test_schedule_merges_with_segment_tags(pool: Pool) -> anyhow::Result<()> {
            let merge_scheduler = MergeScheduler::from_settings(MergeSettings {
                log: LogMergeSettings {
                    min_number_of_segments: 2,
                    ..Default::default()
                },
                ..Default::default()
            });
            let meta = NidxMetadata::new_with_pool(pool).await?;
            let kbid = Uuid::new_v4();
            let shard = Shard::create(&meta.pool, kbid).await?;

            let index = Index::create(&meta.pool, shard.id, "multilingual", VECTOR_CONFIG.into()).await?;

            let hidden_count = 1;
            let visible_count = 2;

            let segment_hidden = Segment::create(
                &meta.pool,
                index.id,
                1i64.into(),
                hidden_count,
                json!({"tags": ["/q/h"]}),
            )
            .await?;
            segment_hidden.mark_ready(&meta.pool, 1000).await?;

            let segment_visible =
                Segment::create(&meta.pool, index.id, 2i64.into(), visible_count, json!({"tags": []})).await?;
            segment_visible.mark_ready(&meta.pool, 1000).await?;

            // Cannot merge (two segments with different tags)
            merge_scheduler.schedule_merges(&meta, 6i64.into()).await?;
            let jobs = get_all_merge_jobs(&meta).await?;
            assert!(jobs.is_empty());

            let segment_hidden2 = Segment::create(
                &meta.pool,
                index.id,
                3i64.into(),
                hidden_count,
                json!({"tags": ["/q/h"]}),
            )
            .await?;
            segment_hidden2.mark_ready(&meta.pool, 1000).await?;

            let segment_visible2 =
                Segment::create(&meta.pool, index.id, 4i64.into(), visible_count, json!({"tags": []})).await?;
            segment_visible2.mark_ready(&meta.pool, 1000).await?;

            // Can merge hidden and visible segments pair-wise
            merge_scheduler.schedule_merges(&meta, 6i64.into()).await?;
            let jobs = get_all_merge_jobs(&meta).await?;
            assert_eq!(jobs.len(), 2);

            for j in jobs {
                let merged_segments = j.segments(&meta.pool).await?;
                assert_eq!(merged_segments.len(), 2);
                // We use different number of records to differentiante hidden/visible segments
                // because the tags field is private outside the vectors index
                assert_eq!(merged_segments[0].records, merged_segments[1].records);
            }

            Ok(())
        }

        async fn get_all_merge_jobs(meta: &NidxMetadata) -> anyhow::Result<Vec<MergeJob>> {
            let mut jobs = vec![];
            while let Some(job) = MergeJob::take(&meta.pool).await? {
                jobs.push(job);
            }
            Ok(jobs)
        }

        #[apply(db_test!)]
        async fn test_schedule_merges_with_many_deletions(pool: Pool) -> anyhow::Result<()> {
            let meta = NidxMetadata::new_with_pool(pool).await?;
            let kbid = Uuid::new_v4();
            let shard = Shard::create(&meta.pool, kbid).await?;
            let index = Index::create(&meta.pool, shard.id, "multilingual", VECTOR_CONFIG.into()).await?;

            let segment = Segment::create(&meta.pool, index.id, 1i64.into(), 50, serde_json::Value::Null).await?;
            segment.mark_ready(&meta.pool, 1000).await?;

            let merge_scheduler = MergeScheduler::from_settings(MergeSettings {
                max_deletions: 2,
                ..Default::default()
            });

            // Just one segment, no need to merge
            merge_scheduler.schedule_merges(&meta, 5i64.into()).await?;
            let jobs = get_all_merge_jobs(&meta).await?;
            assert_eq!(jobs.len(), 0);

            // Add some deletions
            for s in 0i64..5i64 {
                Deletion::create(&meta.pool, index.id, s.into(), &[]).await?;
            }

            // one job has been scheduled for the index
            merge_scheduler.schedule_merges(&meta, 5i64.into()).await?;
            let jobs = get_all_merge_jobs(&meta).await?;
            assert_eq!(jobs.len(), 1);
            assert_eq!(jobs[0].index_id, index.id);
            assert_eq!(jobs[0].seq, 5i64.into());

            Ok(())
        }
    }
}
