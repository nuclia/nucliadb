//! Project an ordered, at-least-once graph event stream into immutable nidx segments.

use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use nidx_lpg::{EDGES, Entity, NODES, Record};
use object_store::ObjectStore;
use uuid::Uuid;

use crate::{
    NidxMetadata,
    lpg_writer::Mutation,
    metadata::{Deletion, Index, IndexId, IndexKind, Segment},
    segment_store::pack_and_upload,
};

#[cfg(test)]
pub(crate) async fn create_test_shard(meta: &NidxMetadata, tenant_id: Uuid) -> crate::errors::NidxResult<Uuid> {
    use nidx_vector::config::{VectorConfig, VectorType};
    let vectors = vec![(
        "default".to_string(),
        VectorConfig::for_paragraphs(VectorType::DenseF32 { dimension: 3 }),
    )];
    let features = [crate::api::shards::LPG_FEATURE].into();
    Ok(crate::api::shards::create_shard(meta, tenant_id, vectors, features)
        .await?
        .id)
}

fn record_change(mutation: &Mutation) -> (i64, &'static str, Option<Record>) {
    let (id, name, entity, labels, properties) = match mutation {
        Mutation::DeleteNode { id } => return (*id, NODES, None),
        Mutation::DeleteEdge { id } => return (*id, EDGES, None),
        Mutation::UpsertNode {
            id,
            labels,
            properties,
            taxonomies,
        } => (
            *id,
            NODES,
            Entity::Node {
                taxonomies: taxonomies.clone(),
            },
            labels,
            properties,
        ),
        Mutation::UpsertEdge {
            id,
            labels,
            properties,
            source,
            destination,
        } => (
            *id,
            EDGES,
            Entity::Edge {
                source: *source,
                destination: *destination,
            },
            labels,
            properties,
        ),
    };
    (
        id,
        name,
        Some(Record {
            id,
            labels: labels.clone(),
            properties: properties.clone(),
            entity,
        }),
    )
}

async fn stage(
    meta: &NidxMetadata,
    storage: Arc<dyn ObjectStore>,
    index_id: IndexId,
    event_id: i64,
    record: Record,
) -> Result<(Segment, i64)> {
    let (dir, data) = tokio::task::spawn_blocking(move || -> Result<_> {
        let dir = tempfile::tempdir()?;
        let segment = nidx_lpg::index_record(dir.path(), record)?;
        Ok((dir, segment))
    })
    .await??;
    // Reserve the blob outside the publication transaction: an interrupted
    // upload stays invisible and the existing purge task can reclaim it.
    let segment = Segment::create(
        &meta.pool,
        index_id,
        event_id.into(),
        data.records as i64,
        serde_json::to_value(data.index_metadata)?,
    )
    .await?;
    let size = pack_and_upload(storage, dir.path(), segment.id.storage_key()).await?;
    Ok((segment, size.try_into()?))
}

/// `event_id` is strictly increasing (not necessarily contiguous) within a shard.
/// The caller delivers events in order. Retried events at or below the committed
/// watermark are no-ops, including retries after shard deletion.
pub async fn apply(
    meta: &NidxMetadata,
    storage: Arc<dyn ObjectStore>,
    tenant_id: Uuid,
    shard_id: Uuid,
    event_id: i64,
    mutation: &Mutation,
) -> Result<()> {
    // Stage before taking any lock: uploads can be slow, and publishers must
    // not occupy all pool connections while waiting for a second connection.
    let (owner, last, deleted): (Uuid, i64, bool) =
        sqlx::query_as("SELECT tenant_id, event_id, deleted FROM lpg_projection_watermarks WHERE shard_id = $1")
            .bind(shard_id)
            .fetch_one(&meta.pool)
            .await?;
    ensure!(owner == tenant_id, "graph shard belongs to a different tenant");
    if deleted || last >= event_id {
        return Ok(());
    }

    let (id, name, record) = record_change(mutation);
    let index = Index::find(&meta.pool, shard_id, IndexKind::Lpg, name).await?;
    let staged = if let Some(record) = record {
        Some(stage(meta, storage, index.id, event_id, record).await?)
    } else {
        None
    };
    let mut tx = meta.transaction().await?;
    // Serialize publication with shard deletion and concurrent retries.
    let reserved = sqlx::query(
        "UPDATE lpg_projection_watermarks SET event_id = $3
         WHERE shard_id = $1 AND tenant_id = $2 AND event_id < $3 AND NOT deleted",
    )
    .bind(shard_id)
    .bind(tenant_id)
    .bind(event_id)
    .execute(&mut *tx)
    .await?;
    if reserved.rows_affected() == 0 {
        return Ok(());
    }

    sqlx::query("UPDATE indexes SET updated_at = clock_timestamp() WHERE id = $1 AND deleted_at IS NULL RETURNING id")
        .bind(index.id)
        .fetch_one(&mut *tx)
        .await
        .context("publishing to deleted graph index")?;
    if let Some((segment, size)) = staged {
        // Do not publish a slow upload already eligible for purge.
        sqlx::query(
            "UPDATE segments SET size_bytes = $2, delete_at = NULL
             WHERE id = $1 AND delete_at > clock_timestamp() RETURNING id",
        )
        .bind(segment.id)
        .bind(size)
        .fetch_one(&mut *tx)
        .await?;
    }
    Deletion::create(&mut *tx, index.id, event_id.into(), &[id.to_string()]).await?;
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{api::shards::delete_shard, indexer, metadata::Shard, scheduler};
    use serde_json::json;

    #[sqlx::test]
    async fn graph_lifecycle_and_replay(pool: sqlx::PgPool) -> Result<()> {
        let meta = NidxMetadata::new_with_pool(pool).await?;
        let storage: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let tenant = Uuid::new_v4();
        let shard = create_test_shard(&meta, tenant).await?;
        let event = |seq, mutation| apply(&meta, storage.clone(), tenant, shard, seq, mutation);
        let nodes = Index::find(&meta.pool, shard, IndexKind::Lpg, NODES).await?;
        let edges = Index::find(&meta.pool, shard, IndexKind::Lpg, EDGES).await?;

        let node = Mutation::UpsertNode {
            id: 1,
            labels: vec!["A".into()],
            properties: json!({"a":"b"}),
            taxonomies: vec!["/a/b".into()],
        };
        let edge = Mutation::UpsertEdge {
            id: 1,
            labels: vec!["E".into()],
            properties: json!({}),
            source: 1,
            destination: 2,
        };
        tokio::try_join!(event(21, &node), event(21, &node))?;
        event(23, &edge).await?;
        assert_eq!(edges.segments(&meta.pool).await?.len(), 1);
        assert_eq!(nodes.segments(&meta.pool).await?.len(), 1);
        indexer::delete_resource(&meta, &shard.to_string(), "1".into(), 101_i64.into()).await?;
        assert_eq!(
            Deletion::for_index_and_seq(&meta.pool, nodes.id, i64::MAX.into())
                .await?
                .len(),
            1
        );
        assert_eq!(
            Deletion::for_index_and_seq(&meta.pool, edges.id, i64::MAX.into())
                .await?
                .len(),
            1
        );
        assert!(
            apply(&meta, storage.clone(), Uuid::new_v4(), shard, 23, &edge)
                .await
                .is_err()
        );

        event(24, &Mutation::DeleteEdge { id: 1 }).await?;
        event(25, &Mutation::DeleteNode { id: 1 }).await?;
        scheduler::purge_deletions(&meta, 1).await?;
        let deletions = Deletion::for_index_and_seq(&meta.pool, nodes.id, i64::MAX.into()).await?;
        assert_eq!(deletions.len(), 1);
        assert_eq!(i64::from(deletions[0].seq), 25);
        delete_shard(&meta, shard).await?;
        scheduler::purge_segments(&meta, &storage).await?;
        scheduler::purge_deletions(&meta, 0).await?;
        scheduler::purge_deleted_shards_and_indexes(&meta).await?;
        delete_shard(&meta, shard).await?;
        event(1000, &node).await?;
        assert!(Shard::get(&meta.pool, shard).await.is_err());
        Ok(())
    }
}
