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

use std::sync::Arc;

use futures::StreamExt;
use object_store::DynObjectStore;
use tracing::*;

use crate::{
    NidxMetadata,
    metadata::{Deletion, Index, MetadataDb, Segment, Shard},
};

/// Purge segments that have not been ready for a while:
/// - Uploads that failed
/// - Recent deletions
pub async fn purge_segments<DB: MetadataDb>(
    meta: &NidxMetadata<DB>,
    storage: &Arc<DynObjectStore>,
) -> anyhow::Result<()> {
    let deleted_segments = Segment::marked_as_deleted(&meta.pool).await?;
    let paths: Vec<_> = deleted_segments.iter().map(|sid| Ok(sid.storage_key())).collect();
    let results = storage
        .delete_stream(futures::stream::iter(paths).boxed())
        .collect::<Vec<_>>()
        .await;

    let mut deleted = Vec::new();
    for (segment_id, result) in deleted_segments.iter().zip(results.iter()) {
        match result {
            Ok(_) | Err(object_store::Error::NotFound { .. }) => deleted.push(*segment_id),
            Err(e) => warn!("Error deleting segment from storage: {e:?}"),
        }
    }
    Segment::delete_many(&meta.pool, &deleted).await?;

    Ok(())
}

pub async fn purge_deletions<DB: MetadataDb>(meta: &NidxMetadata<DB>, oldest_pending_seq: i64) -> anyhow::Result<()> {
    Deletion::purge_obsolete(&meta.pool, oldest_pending_seq).await?;
    Deletion::purge_for_deleted_indexes(&meta.pool).await?;
    Ok(())
}

/// Purge shards and indexes marked to delete when it's safe to do so, i.e.,
/// after all segments and deletions have been removed
pub async fn purge_deleted_shards_and_indexes<DB: MetadataDb>(meta: &NidxMetadata<DB>) -> anyhow::Result<()> {
    Index::purge_deleted(&meta.pool).await?;
    Shard::purge_deleted(&meta.pool).await?;
    Ok(())
}
