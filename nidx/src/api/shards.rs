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

use nidx_vector::config::VectorConfig;
use uuid::Uuid;

use crate::NidxMetadata;
use crate::errors::{NidxError, NidxResult};
use crate::metadata::{Deletion, Index, IndexConfig, IndexKind, MergeJob, Segment, Shard};

pub async fn create_shard(
    meta: &NidxMetadata,
    kbid: Uuid,
    vector_configs: Vec<(String, VectorConfig)>,
    _features: HashSet<&str>,
) -> NidxResult<Shard> {
    if vector_configs.is_empty() {
        return Err(NidxError::invalid("Can't create shard without a vector index"));
    }

    let mut tx = meta.transaction().await?;
    let shard = Shard::create(&mut *tx, kbid).await?;
    Index::create(&mut *tx, shard.id, "text", IndexConfig::new_text()).await?;
    Index::create(&mut *tx, shard.id, "paragraph", IndexConfig::new_paragraph()).await?;
    Index::create(&mut *tx, shard.id, "relation", IndexConfig::new_relation()).await?;
    Index::create(&mut *tx, shard.id, "json", IndexConfig::new_json()).await?;
    for (vectorset_id, config) in vector_configs.into_iter() {
        Index::create(&mut *tx, shard.id, &vectorset_id, config.into()).await?;
    }
    tx.commit().await?;

    Ok(shard)
}

/// Atomically clone a shard by duplicating its metadata (indexes, active segments, and deletions)
/// while sharing immutable segment blobs via `segment_clones`.
pub async fn clone_shard(meta: &NidxMetadata, source_shard_id: Uuid) -> NidxResult<Shard> {
    let mut tx = meta.transaction().await?;
    // Lock the source shard and active indexes FOR SHARE so concurrent deletes cannot mark
    // them deleted and allow `purge_segments` to remove shared blobs before this tx commits.
    let source_shard = Shard::get_for_share(&mut *tx, source_shard_id).await?;
    let source_indexes = Index::for_shard_for_share(&mut *tx, source_shard.id).await?;

    let cloned_shard = Shard::create(&mut *tx, source_shard.kbid).await?;
    for source_index in source_indexes {
        let cloned_index = source_index.clone_to_shard(&mut *tx, cloned_shard.id).await?;
        Segment::clone_for_index(&mut tx, source_index.id, cloned_index.id).await?;
        Deletion::clone_for_index(&mut *tx, source_index.id, cloned_index.id).await?;
    }

    tx.commit().await?;

    Ok(cloned_shard)
}

/// Mark a shard, its indexes and segments for eventual deletion. Delete merge
/// jobs scheduled for its indexes, as we don't want to keep working on it.
/// Segment deletions will be purged eventually by the worker.
pub async fn delete_shard(meta: &NidxMetadata, shard_id: Uuid) -> NidxResult<()> {
    let mut tx = meta.transaction().await?;
    let shard = match Shard::get(&mut *tx, shard_id).await {
        Ok(shard) => shard,
        Err(sqlx::error::Error::RowNotFound) => return Ok(()),
        Err(e) => return Err(e.into()),
    };

    for index in shard.indexes(&mut *tx).await?.into_iter() {
        MergeJob::delete_many_by_index(&mut *tx, index.id).await?;
        Segment::mark_delete_by_index(&mut *tx, index.id).await?;
        index.mark_delete(&mut *tx).await?;
    }

    shard.mark_delete(&mut *tx).await?;
    tx.commit().await?;

    Ok(())
}

pub async fn delete_vectorset(meta: &NidxMetadata, shard_id: Uuid, vectorset: &str) -> NidxResult<()> {
    let mut tx = meta.transaction().await?;

    let count = Index::for_shard(&mut *tx, shard_id)
        .await?
        .iter()
        .filter(|i| i.kind == IndexKind::Vector)
        .count();
    if count <= 1 {
        return Err(NidxError::InvalidRequest("Can't delete the last vectorset".to_string()));
    }

    let index = Index::find(&mut *tx, shard_id, IndexKind::Vector, vectorset).await?;
    MergeJob::delete_many_by_index(&mut *tx, index.id).await?;
    Segment::mark_delete_by_index(&mut *tx, index.id).await?;
    index.mark_delete(&mut *tx).await?;

    tx.commit().await?;

    Ok(())
}

/// Configure pre-warm for multiple shards. If at some point we have more things
/// to configure, don't hesitate to replace the bool for a struct and rename
/// this to configure_shards or whatever
pub async fn configure_prewarm(meta: &NidxMetadata, shard_configs: HashMap<Uuid, bool>) -> NidxResult<()> {
    // REVIEW: accessing the JSON value here breaks an abstraction, but
    // using a transaction and one update per index is costly. We prefer the
    // slow query rather than breaking the abstraction although there's
    // probably a better way

    let mut tx = meta.transaction().await.map_err(NidxError::from)?;

    let shard_ids: Vec<Uuid> = shard_configs.keys().cloned().collect();
    let kind = IndexKind::Vector;
    let indexes: Vec<Index> = sqlx::query_as!(
        Index,
        r#"SELECT indexes.id, shard_id, kind as "kind: IndexKind", name, configuration, updated_at, indexes.deleted_at
               FROM indexes
               JOIN shards ON indexes.shard_id = shards.id
               WHERE shard_id = ANY($1) AND indexes.kind = $2
               FOR UPDATE
            "#,
        &shard_ids,
        kind as IndexKind,
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(NidxError::from)?;

    for index in indexes {
        let prewarm = *shard_configs.get(&index.shard_id).unwrap();
        let mut config = index.config::<VectorConfig>().unwrap();
        if prewarm != config.prewarm {
            config.prewarm = prewarm;
            Index::update_config(&mut *tx, &index.id, IndexConfig::from(config))
                .await
                .map_err(NidxError::from)?;
        }
    }

    tx.commit().await.map_err(NidxError::from)?;

    Ok(())
}
