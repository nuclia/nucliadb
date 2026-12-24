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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use nidx_text::TextConfig;
use nidx_types::Seq;
use nidx_vector::config::{VectorConfig, VectorType};
use object_store::memory::InMemory;
use serde_json::json;
use sqlx::types::time::PrimitiveDateTime;
use tokio::task::JoinSet;
use uuid::Uuid;

use super::*;
use crate::api::shards;
use crate::scheduler::{purge_deleted_shards_and_indexes, purge_deletions, purge_segments, retry_jobs};

const VECTOR_CONFIG: VectorConfig = VectorConfig::for_paragraphs(VectorType::DenseF32 { dimension: 3 });

#[cfg(feature = "sqlite")]
async fn sqlite_metadata(database_url: &str) -> sqlx::Result<NidxMetadata<sqlx::Sqlite>> {
    let settings = MetadataSettings {
        database_url: database_url.to_string(),
        disable_migrations: false,
        idle_timeout_seconds: None,
        max_lifetime_seconds: None,
    };
    NidxMetadata::<sqlx::Sqlite>::new(&settings).await
}

async fn backdate_column<DB: MetadataDb>(
    meta: &NidxMetadata<DB>,
    table: &str,
    column: &str,
    offset_secs: i64,
    where_clause: &str,
) -> sqlx::Result<()> {
    let pool = &meta.pool;
    with_db!(DB, pool, |Db, conn| {
        let mut qb = sqlx::QueryBuilder::<Db>::new(format!("UPDATE {table} SET {column} = "));
        Db::push_now_offset(&mut qb, offset_secs);
        if !where_clause.is_empty() {
            qb.push(" WHERE ").push(where_clause);
        }
        qb.build().execute(conn).await?;
        Ok(())
    })
}

async fn clear_index_configuration<DB: MetadataDb>(meta: &NidxMetadata<DB>, index_id: IndexId) -> sqlx::Result<()> {
    let pool = &meta.pool;
    with_db!(DB, pool, |_Db, conn| {
        sqlx::query("UPDATE indexes SET configuration = NULL WHERE id = $1")
            .bind(index_id)
            .execute(conn)
            .await?;
        Ok(())
    })
}

async fn set_merge_job_retries<DB: MetadataDb>(meta: &NidxMetadata<DB>, job_id: i64, retries: i16) -> sqlx::Result<()> {
    let pool = &meta.pool;
    with_db!(DB, pool, |_Db, conn| {
        sqlx::query("UPDATE merge_jobs SET retries = $1 WHERE id = $2")
            .bind(retries)
            .bind(job_id)
            .execute(conn)
            .await?;
        Ok(())
    })
}

macro_rules! dual_db_test {
    ($name:ident, $scenario:ident) => {
        mod $name {
            use super::*;

            #[sqlx::test(migrations = false)]
            async fn postgres(pool: sqlx::PgPool) -> anyhow::Result<()> {
                let meta = NidxMetadata::new_with_pool(pool).await?;
                $scenario(meta).await
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn sqlite() -> anyhow::Result<()> {
                let dir = tempfile::tempdir()?;
                let url = format!("sqlite://{}", dir.path().join("nidx.db").display());
                let meta = sqlite_metadata(&url).await?;
                $scenario(meta).await
            }
        }
    };
}

async fn scenario_shards_indexes_and_all_kinds<DB: MetadataDb>(meta: NidxMetadata<DB>) -> anyhow::Result<()> {
    let kbid = Uuid::new_v4();
    let shard = Shard::create(&meta.pool, kbid).await?;
    assert_eq!(shard.kbid, kbid);
    assert_eq!(Shard::get(&meta.pool, shard.id).await?.kbid, kbid);
    assert_eq!(Shard::list_ids(&meta.pool).await?, vec![shard.id]);
    assert_eq!(
        Shard::exist_many(&meta.pool, &[shard.id, Uuid::new_v4()]).await?,
        vec![shard.id]
    );
    assert!(Shard::exist_many(&meta.pool, &[]).await?.is_empty());

    let node_vec = VectorConfig::for_relation_nodes(VectorType::DenseF32 { dimension: 3 });
    let edge_vec = VectorConfig::for_relation_edges(VectorType::DenseF32 { dimension: 3 });

    let text = Index::create(&meta.pool, shard.id, "text", IndexConfig::new_text()).await?;
    let paragraph = Index::create(&meta.pool, shard.id, "paragraph", IndexConfig::new_paragraph()).await?;
    let vector = Index::create(&meta.pool, shard.id, "multilingual", VECTOR_CONFIG.into()).await?;
    let relation = Index::create(&meta.pool, shard.id, "relation", IndexConfig::new_relation()).await?;
    let rel_node = Index::create(&meta.pool, shard.id, "rel_node", node_vec.into()).await?;
    let rel_edge = Index::create(&meta.pool, shard.id, "rel_edge", edge_vec.into()).await?;
    let json_idx = Index::create(&meta.pool, shard.id, "json", IndexConfig::new_json()).await?;

    assert_eq!(text.kind, IndexKind::Text);
    assert_eq!(paragraph.kind, IndexKind::Paragraph);
    assert_eq!(vector.kind, IndexKind::Vector);
    assert_eq!(relation.kind, IndexKind::Relation);
    assert_eq!(rel_node.kind, IndexKind::VectorRelationNode);
    assert_eq!(rel_edge.kind, IndexKind::VectorRelationEdge);
    assert_eq!(json_idx.kind, IndexKind::Json);

    let found = Index::find(&meta.pool, shard.id, IndexKind::Vector, "multilingual").await?;
    assert_eq!(found.id, vector.id);
    assert_eq!(Index::for_shard(&meta.pool, shard.id).await?.len(), 7);
    assert_eq!(Index::for_shards(&meta.pool, &[shard.id]).await?.len(), 7);
    assert!(Index::for_shards(&meta.pool, &[]).await?.is_empty());
    assert_eq!(shard.indexes(&meta.pool).await?.len(), 7);
    assert_eq!(
        Index::get_many(&meta.pool, &[&text.id, &vector.id, &json_idx.id])
            .await?
            .len(),
        3
    );
    assert!(Index::get_many(&meta.pool, &[]).await?.is_empty());

    // NULL configuration fallback
    assert_eq!(text.config::<TextConfig>()?.version, 5);
    clear_index_configuration(&meta, text.id).await?;
    assert_eq!(
        Index::get(&meta.pool, text.id).await?.config::<TextConfig>()?.version,
        1
    );

    // Hard delete on an unused index
    json_idx.delete(&meta.pool).await?;
    assert!(matches!(
        Index::get(&meta.pool, json_idx.id).await,
        Err(sqlx::Error::RowNotFound)
    ));
    assert_eq!(Index::for_shard(&meta.pool, shard.id).await?.len(), 6);

    Ok(())
}

async fn scenario_segments_deletions_stats_and_monotonic_ids<DB: MetadataDb>(
    meta: NidxMetadata<DB>,
) -> anyhow::Result<()> {
    assert_eq!(meta.max_seq().await?, 1);

    let shard = Shard::create(&meta.pool, Uuid::new_v4()).await?;
    let vec_idx = Index::create(&meta.pool, shard.id, "multilingual", VECTOR_CONFIG.into()).await?;
    let text_idx = Index::create(&meta.pool, shard.id, "text", IndexConfig::new_text()).await?;

    // Segments, readiness, batch lookups, and stats
    let seg1 = Segment::create(&meta.pool, vec_idx.id, 10i64.into(), 5, json!({"tags": []})).await?;
    assert!(seg1.delete_at.is_some());
    seg1.mark_ready(&meta.pool, 1024).await?;

    let seg2 = Segment::create(&meta.pool, vec_idx.id, 11i64.into(), 7, json!({"tags": []})).await?;
    seg2.mark_ready(&meta.pool, 2048).await?;

    let seg_text = Segment::create(&meta.pool, text_idx.id, 12i64.into(), 3, json!(null)).await?;
    seg_text.mark_ready(&meta.pool, 512).await?;

    assert_eq!(vec_idx.segments(&meta.pool).await?.len(), 2);
    assert_eq!(
        Segment::in_indexes(&meta.pool, &[vec_idx.id, text_idx.id]).await?.len(),
        3
    );
    assert!(Segment::in_indexes(&meta.pool, &[]).await?.is_empty());
    assert_eq!(
        Segment::select_many(&meta.pool, &[seg1.id, seg_text.id]).await?.len(),
        2
    );
    assert!(Segment::select_many(&meta.pool, &[]).await?.is_empty());

    let stats = shard.stats(&meta.pool).await?;
    assert_eq!(stats[&IndexKind::Vector].records, 12);
    assert_eq!(stats[&IndexKind::Vector].size_bytes, 3072);
    assert_eq!(stats[&IndexKind::Text].records, 3);
    assert_eq!(stats[&IndexKind::Text].size_bytes, 512);

    // Deleting latest segment must never reuse its ID
    Segment::delete_many(&meta.pool, &[]).await?;
    Segment::delete_many(&meta.pool, &[seg_text.id]).await?;
    assert!(matches!(
        Segment::delete_many(&meta.pool, &[seg_text.id]).await,
        Err(sqlx::Error::RowNotFound)
    ));
    let seg_after_delete = Segment::create(&meta.pool, text_idx.id, 13i64.into(), 1, json!(null)).await?;
    assert!(
        seg_after_delete.id.sql() > seg_text.id.sql(),
        "segment IDs must stay strictly monotonic after deletion"
    );

    // Mark many for deletion (empty ok, missing -> RowNotFound)
    Segment::mark_many_for_deletion(&meta.pool, &[]).await?;
    Segment::mark_many_for_deletion(&meta.pool, &[seg2.id]).await?;
    assert_eq!(Segment::in_index(&meta.pool, vec_idx.id).await?.len(), 1);
    assert!(matches!(
        Segment::mark_many_for_deletion(&meta.pool, &[SegmentId::from(999_999)]).await,
        Err(sqlx::Error::RowNotFound)
    ));

    // Deletions CRUD & purge_obsolete
    let keys = vec!["doc1/a/title".to_string(), "doc2/a/summary".to_string()];
    let del_new = Deletion::create(&meta.pool, vec_idx.id, 15i64.into(), &keys).await?;
    assert_eq!(del_new.keys, keys);
    Deletion::create(&meta.pool, vec_idx.id, 5i64.into(), &["old".to_string()]).await?;
    assert_eq!(meta.max_seq().await?, 15);

    Deletion::purge_obsolete(&meta.pool, 10).await?;
    let remaining = Deletion::for_index_and_seq(&meta.pool, vec_idx.id, 20i64.into()).await?;
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].seq, Seq::from(15i64));
    assert_eq!(remaining[0].keys, keys);

    Ok(())
}

async fn scenario_timestamps_sync_delay_and_audit<DB: MetadataDb>(meta: NidxMetadata<DB>) -> anyhow::Result<()> {
    let shard = Shard::create(&meta.pool, Uuid::new_v4()).await?;
    let text_idx = Index::create(&meta.pool, shard.id, "text", IndexConfig::new_text()).await?;
    let para_idx = Index::create(&meta.pool, shard.id, "paragraph", IndexConfig::new_paragraph()).await?;

    Index::updated_many(&meta.pool, &[]).await?;

    let mut last = PrimitiveDateTime::MIN.replace_year(2000)?;
    for _ in 0..5 {
        Index::updated_many(&meta.pool, &[text_idx.id]).await?;
        let updated = Index::recently_updated(&meta.pool, &[shard.id], last).await?;
        assert!(!updated.is_empty(), "updated_at must advance strictly");
        let newest = updated.last().unwrap().updated_at;
        assert!(newest > last);
        last = newest;
    }
    assert!(Index::recently_updated(&meta.pool, &[], last).await?.is_empty());

    // sync_delay across all branches (empty, up-to-date, pending updates, failed index IDs)
    assert_eq!(Index::sync_delay(&meta.pool, &[], last, &[]).await?, Duration::ZERO);
    assert_eq!(
        Index::sync_delay(&meta.pool, &[shard.id], last, &[]).await?,
        Duration::ZERO
    );
    let delay_with_updates =
        Index::sync_delay(&meta.pool, &[shard.id], PrimitiveDateTime::MIN.replace_year(2000)?, &[]).await?;
    assert!(delay_with_updates >= Duration::ZERO);

    // Non-empty failed_index_ids exercises the OR id IN (...) / ANY(...) branch even when updated_at <= last
    backdate_column(
        &meta,
        "indexes",
        "updated_at",
        -10,
        &format!("id = {}", text_idx.id.sql()),
    )
    .await?;
    let delay_with_failed = Index::sync_delay(&meta.pool, &[shard.id], last, &[text_idx.id]).await?;
    assert!(
        delay_with_failed >= Duration::from_secs(5),
        "expected sync_delay to reflect failed index age, got {delay_with_failed:?}"
    );

    // Audit storage stats
    let seg_text = Segment::create(&meta.pool, text_idx.id, 1i64.into(), 12, json!(null)).await?;
    seg_text.mark_ready(&meta.pool, 1000).await?;
    let seg_para = Segment::create(&meta.pool, para_idx.id, 1i64.into(), 34, json!(null)).await?;
    seg_para.mark_ready(&meta.pool, 2000).await?;
    Index::updated_many(&meta.pool, &[para_idx.id]).await?;

    let stats = Shard::updated_storage_stats(&meta.pool, last).await?;
    assert_eq!(stats.len(), 1);
    assert_eq!(stats[0].kbid, shard.kbid);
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

async fn scenario_merge_jobs_lifecycle_concurrency_and_retry<DB: MetadataDb>(
    meta: NidxMetadata<DB>,
) -> anyhow::Result<()> {
    let shard = Shard::create(&meta.pool, Uuid::new_v4()).await?;
    let index = Index::create(&meta.pool, shard.id, "multilingual", VECTOR_CONFIG.into()).await?;

    // Segment claiming & rollback when segment is already claimed
    let seg = Segment::create(&meta.pool, index.id, 1i64.into(), 10, json!(null)).await?;
    seg.mark_ready(&meta.pool, 100).await?;
    let job_with_seg = MergeJob::create(&meta, index.id, &[seg.id], 1i64.into(), 1).await?;
    assert_eq!(job_with_seg.segments(&meta.pool).await?.len(), 1);
    assert!(matches!(
        MergeJob::create(&meta, index.id, &[seg.id], 2i64.into(), 1).await,
        Err(sqlx::Error::RowNotFound)
    ));
    MergeJob::delete_many_by_index(&meta.pool, index.id).await?;

    // Priority ordering + state_counts (queued > 1m vs recently_queued < 1m vs running)
    let job_low = MergeJob::create(&meta, index.id, &[], 1i64.into(), 1).await?;
    let job_high = MergeJob::create(&meta, index.id, &[], 1i64.into(), 5).await?;
    let job_old = MergeJob::create(&meta, index.id, &[], 1i64.into(), 1).await?;
    backdate_column(
        &meta,
        "merge_jobs",
        "enqueued_at",
        -120,
        &format!("id = {}", job_old.id),
    )
    .await?;

    let counts = MergeJob::state_counts(&meta.pool).await?;
    assert_eq!(counts.queued, 1);
    assert_eq!(counts.recently_queued, 2);
    assert_eq!(counts.running, 0);

    let taken1 = MergeJob::take(&meta.pool).await?.unwrap();
    assert_eq!(taken1.id, job_high.id);
    let counts = MergeJob::state_counts(&meta.pool).await?;
    assert_eq!(counts.running, 1);
    taken1.keep_alive(&meta.pool).await?;

    let taken2 = MergeJob::take(&meta.pool).await?.unwrap();
    assert_eq!(taken2.id, job_low.id);
    let taken3 = MergeJob::take(&meta.pool).await?.unwrap();
    assert_eq!(taken3.id, job_old.id);
    assert!(MergeJob::take(&meta.pool).await?.is_none());

    // Stuck job retry & permanent failure deletion via retry_jobs()
    backdate_column(&meta, "merge_jobs", "running_at", -120, &format!("id = {}", taken1.id)).await?;
    set_merge_job_retries(&meta, taken2.id, 4).await?;
    backdate_column(&meta, "merge_jobs", "running_at", -120, &format!("id = {}", taken2.id)).await?;

    retry_jobs(&meta).await?;

    // taken1 was requeued with retries=1; taken2 was deleted; taken3 is still running
    let requeued = MergeJob::take(&meta.pool).await?.unwrap();
    assert_eq!(requeued.id, taken1.id);
    assert_eq!(requeued.retries, 1);
    assert!(MergeJob::take(&meta.pool).await?.is_none());
    let counts = MergeJob::state_counts(&meta.pool).await?;
    assert_eq!(counts.running, 2);

    requeued.finish(&meta.pool).await?;
    taken3.finish(&meta.pool).await?;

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

    Ok(())
}

async fn scenario_mergeable_segments_tags_and_deletions<DB: MetadataDb>(meta: NidxMetadata<DB>) -> anyhow::Result<()> {
    let shard = Shard::create(&meta.pool, Uuid::new_v4()).await?;
    let vec_idx = Index::create(&meta.pool, shard.id, "multilingual", VECTOR_CONFIG.into()).await?;

    // Tag grouping: different vector tags cannot merge together
    let s1 = Segment::create(&meta.pool, vec_idx.id, 1i64.into(), 10, json!({"tags": []})).await?;
    s1.mark_ready(&meta.pool, 100).await?;
    let s2 = Segment::create(&meta.pool, vec_idx.id, 2i64.into(), 20, json!({"tags": ["/q/h"]})).await?;
    s2.mark_ready(&meta.pool, 100).await?;
    assert!(
        MergeJob::mergeable_segments(&meta.pool, 5i64.into(), 10)
            .await?
            .is_empty()
    );

    let s3 = Segment::create(&meta.pool, vec_idx.id, 3i64.into(), 15, json!({"tags": []})).await?;
    s3.mark_ready(&meta.pool, 100).await?;
    let groups = MergeJob::mergeable_segments(&meta.pool, 5i64.into(), 10).await?;
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].segments, vec![(s3.id, 15, false), (s1.id, 10, false)]);

    // Deletion window forced merge (ROW_NUMBER() OVER) with a single segment + > max_deletions deletions
    let text_idx = Index::create(&meta.pool, shard.id, "text", IndexConfig::new_text()).await?;
    let st = Segment::create(&meta.pool, text_idx.id, 1i64.into(), 50, json!(null)).await?;
    st.mark_ready(&meta.pool, 500).await?;

    // 2 deletions with max_deletions=2 -> not enough to force merge a single segment
    for seq in [2i64, 3i64] {
        Deletion::create(&meta.pool, text_idx.id, seq.into(), &["k".to_string()]).await?;
    }
    let groups = MergeJob::mergeable_segments(&meta.pool, 10i64.into(), 2).await?;
    assert!(groups.iter().all(|g| g.id != text_idx.id));

    // Adding a 3rd deletion exceeds max_deletions=2 -> window seq is 3, so segment seq=1 < 3 gets force_merge=true
    Deletion::create(&meta.pool, text_idx.id, 4i64.into(), &["k".to_string()]).await?;
    let groups = MergeJob::mergeable_segments(&meta.pool, 10i64.into(), 2).await?;
    let text_group = groups
        .iter()
        .find(|g| g.id == text_idx.id)
        .expect("expected forced merge group");
    assert_eq!(text_group.segments, vec![(st.id, 50, true)]);

    Ok(())
}

async fn scenario_shard_lifecycle_prewarm_and_purge<DB: MetadataDb>(meta: NidxMetadata<DB>) -> anyhow::Result<()> {
    let storage: Arc<object_store::DynObjectStore> = Arc::new(InMemory::new());

    let vector_configs = vec![
        ("multilingual".to_string(), VECTOR_CONFIG),
        ("english".to_string(), VECTOR_CONFIG),
    ];
    let shard = shards::create_shard(&meta, Uuid::new_v4(), vector_configs.clone(), HashSet::new()).await?;
    let survivor = shards::create_shard(
        &meta,
        Uuid::new_v4(),
        vec![("english".to_string(), VECTOR_CONFIG)],
        HashSet::new(),
    )
    .await?;

    // configure_prewarm (exercises FOR UPDATE dialect path + update_config)
    shards::configure_prewarm(&meta, HashMap::from([(shard.id, true), (survivor.id, true)])).await?;
    for idx in Index::for_shards(&meta.pool, &[shard.id, survivor.id]).await? {
        if idx.kind == IndexKind::Vector {
            assert!(idx.config::<VectorConfig>()?.prewarm);
        }
    }
    shards::configure_prewarm(&meta, HashMap::from([(shard.id, false)])).await?;
    for idx in Index::for_shard(&meta.pool, shard.id).await? {
        if idx.kind == IndexKind::Vector {
            assert!(!idx.config::<VectorConfig>()?.prewarm);
        }
    }

    // delete_vectorset: deleting one of two succeeds; deleting the last fails
    shards::delete_vectorset(&meta, shard.id, "english").await?;
    assert!(shards::delete_vectorset(&meta, shard.id, "multilingual").await.is_err());

    // Populate segments, deletions, and a merge job on the shard to be deleted
    for idx in Index::for_shard(&meta.pool, shard.id).await? {
        let seg = Segment::create(&meta.pool, idx.id, 1i64.into(), 5, json!(null)).await?;
        seg.mark_ready(&meta.pool, 128).await?;
        Deletion::create(&meta.pool, idx.id, 2i64.into(), &["k".to_string()]).await?;
        MergeJob::create(&meta, idx.id, &[seg.id], 2i64.into(), 1).await?;
    }

    // Also add an expired segment on survivor to verify delete_at < NOW() purging
    let survivor_text = Index::find(&meta.pool, survivor.id, IndexKind::Text, "text").await?;
    let active_seg = Segment::create(&meta.pool, survivor_text.id, 1i64.into(), 5, json!(null)).await?;
    active_seg.mark_ready(&meta.pool, 128).await?;
    let expired_seg = Segment::create(&meta.pool, survivor_text.id, 2i64.into(), 5, json!(null)).await?;
    backdate_column(
        &meta,
        "segments",
        "delete_at",
        -60,
        &format!("id = {}", expired_seg.id.sql()),
    )
    .await?;

    // Delete shard (and verify idempotency on already-deleted / unknown shard)
    shards::delete_shard(&meta, shard.id).await?;
    shards::delete_shard(&meta, shard.id).await?;
    assert!(matches!(
        Shard::get(&meta.pool, shard.id).await,
        Err(sqlx::Error::RowNotFound)
    ));
    assert!(!Index::marked_to_delete(&meta.pool).await?.is_empty());

    let to_purge = Segment::marked_as_deleted(&meta.pool).await?;
    assert!(to_purge.contains(&expired_seg.id));
    assert!(to_purge.len() >= 6);

    purge_segments(&meta, &storage).await?;
    purge_deletions(&meta, 100).await?;
    purge_deleted_shards_and_indexes(&meta).await?;

    assert_eq!(Shard::list_ids(&meta.pool).await?, vec![survivor.id]);
    assert!(Index::marked_to_delete(&meta.pool).await?.is_empty());
    assert_eq!(Segment::in_index(&meta.pool, survivor_text.id).await?.len(), 1);
    assert!(Segment::select_many(&meta.pool, &[expired_seg.id]).await?.is_empty());

    Ok(())
}

async fn scenario_index_request_ack_floor_and_cleanup<DB: MetadataDb>(meta: NidxMetadata<DB>) -> anyhow::Result<()> {
    let req1 = IndexRequest::create(&meta.pool).await?;
    req1.delete(&meta.pool).await?;
    assert_eq!(IndexRequest::last_ack_seq(&meta.pool).await?, 1);

    let req2 = IndexRequest::create(&meta.pool).await?;
    assert_eq!(IndexRequest::last_ack_seq(&meta.pool).await?, 1);
    req2.delete(&meta.pool).await?;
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

    // Stale in-flight request gets removed by delete_old without touching a fresh request
    let stale = IndexRequest::create(&meta.pool).await?;
    let fresh = IndexRequest::create(&meta.pool).await?;
    backdate_column(
        &meta,
        "index_requests",
        "received_at",
        -120,
        &format!("seq = {}", i64::from(stale.seq())),
    )
    .await?;
    IndexRequest::delete_old(&meta.pool).await?;
    assert_eq!(
        IndexRequest::last_ack_seq(&meta.pool).await?,
        i64::from(fresh.seq()) - 1
    );
    fresh.delete(&meta.pool).await?;
    assert_eq!(IndexRequest::last_ack_seq(&meta.pool).await?, i64::from(fresh.seq()));

    Ok(())
}

async fn scenario_concurrent_writers_and_readers<DB: MetadataDb>(meta: NidxMetadata<DB>) -> anyhow::Result<()> {
    let mut tasks = JoinSet::new();

    for writer_idx in 0..4 {
        let meta = meta.clone();
        tasks.spawn(async move {
            for iter in 0..5 {
                let shard = shards::create_shard(
                    &meta,
                    Uuid::new_v4(),
                    vec![("default".to_string(), VECTOR_CONFIG)],
                    HashSet::new(),
                )
                .await?;
                let indexes = Index::for_shard(&meta.pool, shard.id).await?;
                let text_idx = indexes.iter().find(|i| i.kind == IndexKind::Text).unwrap();
                let seg = Segment::create(
                    &meta.pool,
                    text_idx.id,
                    Seq::from((writer_idx * 10 + iter + 1) as i64),
                    1,
                    json!(null),
                )
                .await?;
                let mut tx = meta.transaction().await?;
                seg.mark_ready(&mut tx, 64).await?;
                tx.commit().await?;
                Index::updated_many(&meta.pool, &[text_idx.id]).await?;
            }
            Ok::<_, anyhow::Error>(())
        });
    }

    for _ in 0..4 {
        let meta = meta.clone();
        tasks.spawn(async move {
            let since = PrimitiveDateTime::MIN.replace_year(2000)?;
            for _ in 0..10 {
                let shard_ids = Shard::list_ids(&meta.pool).await?;
                let _ = Index::recently_updated(&meta.pool, &shard_ids, since).await?;
            }
            Ok::<_, anyhow::Error>(())
        });
    }

    for result in tasks.join_all().await {
        result?;
    }

    assert_eq!(Shard::list_ids(&meta.pool).await?.len(), 20);
    Ok(())
}

dual_db_test!(shards_indexes_and_all_kinds, scenario_shards_indexes_and_all_kinds);
dual_db_test!(
    segments_deletions_stats_and_monotonic_ids,
    scenario_segments_deletions_stats_and_monotonic_ids
);
dual_db_test!(
    timestamps_sync_delay_and_audit,
    scenario_timestamps_sync_delay_and_audit
);
dual_db_test!(
    merge_jobs_lifecycle_concurrency_and_retry,
    scenario_merge_jobs_lifecycle_concurrency_and_retry
);
dual_db_test!(
    mergeable_segments_tags_and_deletions,
    scenario_mergeable_segments_tags_and_deletions
);
dual_db_test!(
    shard_lifecycle_prewarm_and_purge,
    scenario_shard_lifecycle_prewarm_and_purge
);
dual_db_test!(
    index_request_ack_floor_and_cleanup,
    scenario_index_request_ack_floor_and_cleanup
);
dual_db_test!(concurrent_writers_and_readers, scenario_concurrent_writers_and_readers);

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
mod sqlite_specific {
    use super::*;
    use crate::import_export::{export_shard, import_shard};

    #[tokio::test]
    async fn pragmas_and_in_memory_url() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let url = format!("sqlite://{}", dir.path().join("nidx.db").display());
        let file_meta = sqlite_metadata(&url).await?;

        let journal_mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&file_meta.pool)
            .await?;
        assert_eq!(journal_mode.to_lowercase(), "wal");
        let synchronous: i64 = sqlx::query_scalar("PRAGMA synchronous")
            .fetch_one(&file_meta.pool)
            .await?;
        assert_eq!(synchronous, 1); // NORMAL = 1
        let foreign_keys: i64 = sqlx::query_scalar("PRAGMA foreign_keys")
            .fetch_one(&file_meta.pool)
            .await?;
        assert_eq!(foreign_keys, 1);

        // In-memory SQLite URL also migrates and persists across pooled connections
        let mem_meta = sqlite_metadata("sqlite::memory:").await?;
        let shard = Shard::create(&mem_meta.pool, Uuid::new_v4()).await?;
        assert_eq!(Shard::get(&mem_meta.pool, shard.id).await?.id, shard.id);

        Ok(())
    }

    #[tokio::test]
    async fn import_export_returns_clear_error() -> anyhow::Result<()> {
        let meta = sqlite_metadata("sqlite::memory:").await?;
        let storage = Arc::new(InMemory::new());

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
