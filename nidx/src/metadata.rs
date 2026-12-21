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

// Metadata query methods return explicit `impl Future + Send` to avoid rustc's
// higher-ranked lifetime `Send` bug with `sqlx::Acquire` (sqlx#1015).
#![allow(clippy::manual_async_fn)]

mod deletion;
mod dialect;
mod index;
mod index_request;
mod merge_job;
mod segment;
mod shard;

pub use deletion::*;
pub use dialect::*;
pub use index::*;
pub use index_request::*;
pub use merge_job::*;
pub use segment::*;
pub use shard::*;
pub use sqlx::Postgres;
#[cfg(feature = "sqlite")]
pub use sqlx::Sqlite;

use crate::settings::MetadataSettings;

pub struct NidxMetadata<DB: MetadataDb = sqlx::Postgres> {
    pub pool: sqlx::Pool<DB>,
}

impl<DB: MetadataDb> Clone for NidxMetadata<DB> {
    fn clone(&self) -> Self {
        Self {
            pool: self.pool.clone(),
        }
    }
}

impl<DB: MetadataDb> std::fmt::Debug for NidxMetadata<DB> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NidxMetadata").field("pool", &self.pool).finish()
    }
}

impl<DB: MetadataDb> NidxMetadata<DB> {
    pub async fn new(settings: &MetadataSettings) -> sqlx::Result<Self> {
        let pool = DB::connect_pool(settings).await?;

        if !settings.disable_migrations {
            DB::run_migrations(&pool).await?;
        }

        Ok(NidxMetadata { pool })
    }

    pub async fn new_with_pool(pool: sqlx::Pool<DB>) -> sqlx::Result<Self> {
        DB::run_migrations(&pool).await?;
        Ok(NidxMetadata { pool })
    }

    pub async fn transaction(&self) -> sqlx::Result<sqlx::Transaction<'_, DB>> {
        DB::begin_write_transaction(&self.pool).await
    }

    pub async fn read_snapshot(&self) -> sqlx::Result<sqlx::Transaction<'_, DB>> {
        DB::begin_read_snapshot(&self.pool).await
    }

    pub fn pg_pool(&self) -> anyhow::Result<&sqlx::PgPool> {
        DB::as_pg_pool(&self.pool).ok_or_else(|| {
            anyhow::anyhow!("Shard import/export is only supported with the PostgreSQL metadata backend")
        })
    }

    /// Used by nidx_binding to insert in seq order (we don't have NATS to keep sequence)
    pub async fn max_seq(&self) -> sqlx::Result<i64> {
        let pool = &self.pool;
        let seqs: Vec<i64> = with_db!(DB, pool, |_Db, conn| {
            sqlx::query_scalar(
                "SELECT COALESCE(MAX(seq), 1) FROM segments
                 UNION
                 SELECT COALESCE(MAX(seq), 1) FROM deletions",
            )
            .fetch_all(conn)
            .await?
        });
        Ok(*seqs.iter().max().unwrap_or(&1))
    }
}

#[cfg(test)]
mod tests {
    use nidx_vector::config::{VectorConfig, VectorType};
    use shard::Shard;
    use uuid::Uuid;

    use super::*;

    const VECTOR_CONFIG: VectorConfig = VectorConfig::for_paragraphs(VectorType::DenseF32 { dimension: 3 });

    #[sqlx::test(migrations = false)]
    async fn create_and_find_index(pool: sqlx::PgPool) {
        let meta = NidxMetadata::new_with_pool(pool).await.unwrap();
        let kbid = Uuid::new_v4();
        let shard = Shard::create(&meta.pool, kbid).await.unwrap();
        assert_eq!(shard.kbid, kbid);

        let index = Index::create(&meta.pool, shard.id, "multilingual", VECTOR_CONFIG.into())
            .await
            .unwrap();
        assert_eq!(index.shard_id, shard.id);
        assert_eq!(index.kind, IndexKind::Vector);
        assert_eq!(index.name, "multilingual");

        let found = Index::find(&meta.pool, shard.id, IndexKind::Vector, "multilingual")
            .await
            .unwrap();
        assert_eq!(found.id, index.id);
        assert_eq!(found.shard_id, shard.id);
        assert_eq!(found.kind, IndexKind::Vector);
        assert_eq!(found.name, "multilingual");
    }

    #[tokio::test]
    async fn sqlite_url_rejected_by_postgres_backend() {
        let settings = MetadataSettings {
            database_url: "sqlite::memory:".to_string(),
            disable_migrations: false,
            idle_timeout_seconds: None,
            max_lifetime_seconds: None,
        };
        let err = NidxMetadata::<sqlx::Postgres>::new(&settings).await.unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("SQLite"), "unexpected error message: {msg}");
    }

    #[cfg(feature = "sqlite")]
    mod sqlite_tests {
        use std::sync::Arc;

        use nidx_text::TextConfig;
        use nidx_types::Seq;
        use serde_json::json;
        use sqlx::types::time::PrimitiveDateTime;
        use tempfile::tempdir;
        use tokio::task::JoinSet;

        use super::*;
        use crate::import_export::{export_shard, import_shard};

        async fn sqlite_metadata(path: &std::path::Path) -> NidxMetadata<sqlx::Sqlite> {
            let settings = MetadataSettings {
                database_url: format!("sqlite://{}", path.display()),
                disable_migrations: false,
                idle_timeout_seconds: None,
                max_lifetime_seconds: None,
            };
            NidxMetadata::<sqlx::Sqlite>::new(&settings).await.unwrap()
        }

        #[tokio::test]
        async fn test_sqlite_pragmas_crud_and_id_monotonicity() -> anyhow::Result<()> {
            let dir = tempdir()?;
            let db_path = dir.path().join("nidx.db");
            let meta = sqlite_metadata(&db_path).await;

            // Verify connection pragmas
            let journal_mode: String = sqlx::query_scalar("PRAGMA journal_mode").fetch_one(&meta.pool).await?;
            assert_eq!(journal_mode.to_lowercase(), "wal");
            let synchronous: i64 = sqlx::query_scalar("PRAGMA synchronous").fetch_one(&meta.pool).await?;
            assert_eq!(synchronous, 1); // NORMAL = 1
            let foreign_keys: i64 = sqlx::query_scalar("PRAGMA foreign_keys").fetch_one(&meta.pool).await?;
            assert_eq!(foreign_keys, 1);

            assert_eq!(meta.max_seq().await?, 1);

            // Shard & index CRUD
            let kbid = Uuid::new_v4();
            let shard = Shard::create(&meta.pool, kbid).await?;
            assert_eq!(Shard::get(&meta.pool, shard.id).await?.kbid, kbid);
            assert_eq!(Shard::list_ids(&meta.pool).await?, vec![shard.id]);
            assert_eq!(
                Shard::exist_many(&meta.pool, &[shard.id, Uuid::new_v4()]).await?,
                vec![shard.id]
            );

            let text_idx = Index::create(&meta.pool, shard.id, "text", IndexConfig::new_text()).await?;
            assert_eq!(text_idx.config::<TextConfig>()?.version, 5);
            sqlx::query("UPDATE indexes SET configuration = NULL WHERE id = $1")
                .bind(text_idx.id)
                .execute(&meta.pool)
                .await?;
            assert_eq!(
                Index::get(&meta.pool, text_idx.id)
                    .await?
                    .config::<TextConfig>()?
                    .version,
                1
            );

            let vec_idx = Index::create(&meta.pool, shard.id, "multilingual", VECTOR_CONFIG.into()).await?;
            let found = Index::find(&meta.pool, shard.id, IndexKind::Vector, "multilingual").await?;
            assert_eq!(found.id, vec_idx.id);
            assert_eq!(Index::for_shard(&meta.pool, shard.id).await?.len(), 2);
            assert_eq!(Index::for_shards(&meta.pool, &[shard.id]).await?.len(), 2);
            assert_eq!(
                Index::get_many(&meta.pool, &[&text_idx.id, &vec_idx.id]).await?.len(),
                2
            );

            // Segments & AUTOINCREMENT non-reuse after deletion
            let seg1 = Segment::create(&meta.pool, vec_idx.id, 10i64.into(), 5, json!({"tags": []})).await?;
            seg1.mark_ready(&meta.pool, 1024).await?;
            let seg2 = Segment::create(&meta.pool, vec_idx.id, 11i64.into(), 7, json!({"tags": []})).await?;
            seg2.mark_ready(&meta.pool, 2048).await?;
            assert!(seg2.id.sql() > seg1.id.sql());

            let stats = shard.stats(&meta.pool).await?;
            assert_eq!(stats[&IndexKind::Vector].records, 12);
            assert_eq!(stats[&IndexKind::Vector].size_bytes, 3072);

            Segment::delete_many(&meta.pool, &[seg2.id]).await?;
            let seg3 = Segment::create(&meta.pool, vec_idx.id, 12i64.into(), 3, json!({"tags": []})).await?;
            assert!(
                seg3.id.sql() > seg2.id.sql(),
                "AUTOINCREMENT must never reuse deleted segment IDs"
            );

            // Deletions with JSON array keys
            let keys = vec!["doc1/a/title".to_string(), "doc2/a/summary".to_string()];
            let del = Deletion::create(&meta.pool, vec_idx.id, 15i64.into(), &keys).await?;
            assert_eq!(del.keys, keys);
            let fetched = Deletion::for_index_and_seq(&meta.pool, vec_idx.id, 15i64.into()).await?;
            assert_eq!(fetched.len(), 1);
            assert_eq!(fetched[0].keys, keys);
            assert_eq!(meta.max_seq().await?, 15);

            // Purge deletions older than active segment
            Deletion::create(&meta.pool, vec_idx.id, 5i64.into(), &["old".to_string()]).await?;
            Deletion::purge_obsolete(&meta.pool, 10).await?;
            let remaining = Deletion::for_index_and_seq(&meta.pool, vec_idx.id, 20i64.into()).await?;
            assert_eq!(remaining.len(), 1);
            assert_eq!(remaining[0].seq, Seq::from(15i64));

            Ok(())
        }

        #[tokio::test]
        async fn test_sqlite_monotonic_timestamps_and_audit() -> anyhow::Result<()> {
            let dir = tempdir()?;
            let meta = sqlite_metadata(&dir.path().join("nidx.db")).await;

            let shard = Shard::create(&meta.pool, Uuid::new_v4()).await?;
            let text_idx = Index::create(&meta.pool, shard.id, "text", IndexConfig::new_text()).await?;
            let para_idx = Index::create(&meta.pool, shard.id, "paragraph", IndexConfig::new_paragraph()).await?;

            let mut last = PrimitiveDateTime::MIN.replace_year(2000)?;
            for _ in 0..5 {
                Index::updated_many(&meta.pool, &[text_idx.id]).await?;
                let updated = Index::recently_updated(&meta.pool, &[shard.id], last).await?;
                assert!(!updated.is_empty(), "strictly monotonic timestamp must advance");
                let newest = updated.last().unwrap().updated_at;
                assert!(newest > last);
                last = newest;
            }

            let delay =
                Index::sync_delay(&meta.pool, &[shard.id], PrimitiveDateTime::MIN.replace_year(2000)?, &[]).await?;
            assert!(delay >= std::time::Duration::ZERO);
            assert_eq!(
                Index::sync_delay(&meta.pool, &[shard.id], last, &[]).await?,
                std::time::Duration::ZERO
            );

            let seg_text = Segment::create(&meta.pool, text_idx.id, 1i64.into(), 12, json!(null)).await?;
            seg_text.mark_ready(&meta.pool, 1000).await?;
            let seg_para = Segment::create(&meta.pool, para_idx.id, 1i64.into(), 34, json!(null)).await?;
            seg_para.mark_ready(&meta.pool, 2000).await?;
            Index::updated_many(&meta.pool, &[para_idx.id]).await?;

            let stats = Shard::updated_storage_stats(&meta.pool, last).await?;
            assert_eq!(stats.len(), 1);
            assert_eq!(stats[0].fields, 12);
            assert_eq!(stats[0].paragraphs, 34);
            assert_eq!(stats[0].bytes, 3000);
            assert!(
                Shard::updated_storage_stats(&meta.pool, stats[0].last_update)
                    .await?
                    .is_empty()
            );

            Ok(())
        }

        #[tokio::test]
        async fn test_sqlite_merge_jobs_priority_concurrency_and_mergeable() -> anyhow::Result<()> {
            let dir = tempdir()?;
            let meta = sqlite_metadata(&dir.path().join("nidx.db")).await;

            let shard = Shard::create(&meta.pool, Uuid::new_v4()).await?;
            let index = Index::create(&meta.pool, shard.id, "multilingual", VECTOR_CONFIG.into()).await?;

            // Priority ordering
            let job_low = MergeJob::create(&meta, index.id, &[], 1i64.into(), 1).await?;
            let job_high = MergeJob::create(&meta, index.id, &[], 1i64.into(), 5).await?;
            let job_low2 = MergeJob::create(&meta, index.id, &[], 1i64.into(), 1).await?;

            let counts = MergeJob::state_counts(&meta.pool).await?;
            assert_eq!(counts.queued + counts.recently_queued, 3);
            assert_eq!(counts.running, 0);

            assert_eq!(MergeJob::take(&meta.pool).await?.unwrap().id, job_high.id);
            let counts = MergeJob::state_counts(&meta.pool).await?;
            assert_eq!(counts.running, 1);
            assert_eq!(MergeJob::take(&meta.pool).await?.unwrap().id, job_low.id);
            assert_eq!(MergeJob::take(&meta.pool).await?.unwrap().id, job_low2.id);
            assert!(MergeJob::take(&meta.pool).await?.is_none());

            job_high.keep_alive(&meta.pool).await?;
            job_high.finish(&meta.pool).await?;
            job_low.finish(&meta.pool).await?;
            job_low2.finish(&meta.pool).await?;

            // Concurrent take: 8 tasks racing on 1 job over 10 attempts
            for attempt in 0..10 {
                let job = MergeJob::create(&meta, index.id, &[], 1i64.into(), 1).await?;
                let mut tasks = JoinSet::new();
                for _ in 0..8 {
                    let meta2 = meta.clone();
                    tasks.spawn(async move { MergeJob::take(&meta2.pool).await.unwrap().is_some() });
                }
                let results = tasks.join_all().await;
                let taken_jobs = results.iter().filter(|x| **x).count();
                assert_eq!(taken_jobs, 1, "Multiple jobs taken at attempt {attempt}");
                job.finish(&meta.pool).await?;
            }

            // Mergeable segments grouped by vector tags
            let s1 = Segment::create(&meta.pool, index.id, 1i64.into(), 10, json!({"tags": []})).await?;
            s1.mark_ready(&meta.pool, 100).await?;
            let s2 = Segment::create(&meta.pool, index.id, 2i64.into(), 20, json!({"tags": ["/q/h"]})).await?;
            s2.mark_ready(&meta.pool, 100).await?;
            assert!(
                MergeJob::mergeable_segments(&meta.pool, 5i64.into(), 10)
                    .await?
                    .is_empty()
            );

            let s3 = Segment::create(&meta.pool, index.id, 3i64.into(), 15, json!({"tags": []})).await?;
            s3.mark_ready(&meta.pool, 100).await?;
            let groups = MergeJob::mergeable_segments(&meta.pool, 5i64.into(), 10).await?;
            assert_eq!(groups.len(), 1);
            assert_eq!(groups[0].segments.len(), 2);
            assert_eq!(groups[0].segments[0].0, s3.id);
            assert_eq!(groups[0].segments[1].0, s1.id);

            Ok(())
        }

        #[tokio::test]
        async fn test_sqlite_index_request_ack_floor() -> anyhow::Result<()> {
            let dir = tempdir()?;
            let meta = sqlite_metadata(&dir.path().join("nidx.db")).await;

            assert_eq!(IndexRequest::last_ack_seq(&meta.pool).await?, 1);

            let req = IndexRequest::create(&meta.pool).await?;
            req.delete(&meta.pool).await?;
            assert_eq!(IndexRequest::last_ack_seq(&meta.pool).await?, 1);

            let req = IndexRequest::create(&meta.pool).await?;
            assert_eq!(IndexRequest::last_ack_seq(&meta.pool).await?, 1);
            req.delete(&meta.pool).await?;
            assert_eq!(IndexRequest::last_ack_seq(&meta.pool).await?, 2);

            let req3 = IndexRequest::create(&meta.pool).await?;
            let req4 = IndexRequest::create(&meta.pool).await?;
            let req5 = IndexRequest::create(&meta.pool).await?;
            assert_eq!(IndexRequest::last_ack_seq(&meta.pool).await?, 2);
            req4.delete(&meta.pool).await?;
            assert_eq!(IndexRequest::last_ack_seq(&meta.pool).await?, 2);
            req3.delete(&meta.pool).await?;
            assert_eq!(IndexRequest::last_ack_seq(&meta.pool).await?, 4);
            req5.delete(&meta.pool).await?;
            assert_eq!(IndexRequest::last_ack_seq(&meta.pool).await?, 5);

            Ok(())
        }

        #[tokio::test]
        async fn test_sqlite_import_export_returns_clear_error() -> anyhow::Result<()> {
            let dir = tempdir()?;
            let meta = sqlite_metadata(&dir.path().join("nidx.db")).await;
            let storage = Arc::new(object_store::memory::InMemory::new());

            let export_err = export_shard(meta.clone(), storage.clone(), Uuid::new_v4(), None, Vec::new())
                .await
                .unwrap_err();
            assert!(
                export_err.to_string().contains("PostgreSQL"),
                "unexpected export error: {export_err}"
            );

            let import_err = import_shard(meta, storage, std::io::empty()).await.unwrap_err();
            assert!(
                import_err.to_string().contains("PostgreSQL"),
                "unexpected import error: {import_err}"
            );

            Ok(())
        }
    }
}
