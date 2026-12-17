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

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::anyhow;
use nidx_paragraph::ParagraphIndexer;
use nidx_relation::RelationIndexer;
use nidx_text::TextIndexer;
use nidx_types::{OpenIndexMetadata, SegmentMetadata, Seq};
use nidx_vector::VectorIndexer;
use object_store::DynObjectStore;
use serde::Deserialize;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::*;

use crate::{
    NidxMetadata, Settings,
    metadata::{Deletion, Index, IndexKind, MergeJob, NewSegment, Segment},
    metrics::{IndexKindLabels, OperationStatusLabels, worker::*},
    segment_store::{download_segment, pack_and_upload},
    utilization_tracker::UtilizationTracker,
};

pub async fn run(settings: Settings, shutdown: CancellationToken) -> anyhow::Result<()> {
    let storage = settings.storage.as_ref().unwrap().object_store.clone();
    let meta = settings.metadata.clone();

    let work_path = match &settings.work_path {
        Some(work_path) => PathBuf::from(work_path),
        None => tempfile::env::temp_dir(),
    };

    let utilization = UtilizationTracker::new(|busy, duration| {
        WORKER_BUSY.get_or_create(&busy.into()).inc_by(duration.as_secs_f64());
    });

    while !shutdown.is_cancelled() {
        let job = MergeJob::take(&meta.pool).await?;
        if let Some(job) = job {
            utilization.busy().await;
            let span = info_span!("worker_job", ?job.id);
            info!(job.id, "Running job");

            // Start keep alive to mark progress
            let pool = meta.pool.clone();
            let job2 = job.clone();
            let keepalive = tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(45)).await;
                    job2.keep_alive(&pool).await.unwrap();
                }
            });

            match run_job(&meta, &job, storage.clone(), &work_path).instrument(span).await {
                Ok(_) => {
                    MERGE_COUNTER.get_or_create(&OperationStatusLabels::success()).inc();
                    info!(job.id, "Job completed")
                }
                Err(e) => {
                    MERGE_COUNTER.get_or_create(&OperationStatusLabels::failure()).inc();
                    error!(job.id, "Merge job failed: {e:?}")
                }
            }

            // Stop keep alives
            keepalive.abort();
        } else {
            utilization.idle().await;
            debug!("No jobs, waiting for more");
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(5)) => {},
                _ = shutdown.cancelled() => {},
            }
        }
    }

    Ok(())
}

/// This structure (its trait) is passed to the indexes in order to open a searcher.
/// This implementation of the trait takes the data in the format available to a worker
/// that is merging segments for an index: a list of DB models for Segments and Deletions.
struct MergeInputs {
    work_dir: PathBuf,
    segments: Vec<Segment>,
    deletions: Vec<Deletion>,
}

impl<T: for<'de> Deserialize<'de>> OpenIndexMetadata<T> for MergeInputs {
    fn segments(&self) -> impl DoubleEndedIterator<Item = (SegmentMetadata<T>, Seq)> {
        self.segments
            .iter()
            .enumerate()
            .map(|(idx, segment)| (segment.metadata(self.work_dir.join(idx.to_string())), segment.seq))
    }

    fn deletions(&self) -> impl DoubleEndedIterator<Item = (&String, Seq)> {
        self.deletions
            .iter()
            .flat_map(|del| del.keys.iter().map(|key| (key, del.seq)))
    }
}

pub async fn run_job(
    meta: &NidxMetadata,
    job: &MergeJob,
    storage: Arc<DynObjectStore>,
    work_path: &Path,
) -> anyhow::Result<()> {
    let t = Instant::now();
    let segments = job.segments(&meta.pool).await?;
    let index = Index::get(&meta.pool, job.index_id).await?;
    for s in &segments {
        assert!(
            s.index_id == index.id,
            "Jobs must only use segments from a single index or we could end with a multi-index merge!"
        );
    }
    let segment_ids = segments.iter().map(|s| s.id).collect::<Vec<_>>();
    let deletions = Deletion::for_index_and_seq(&meta.pool, index.id, job.seq).await?;
    let download_dir = tempfile::tempdir_in(work_path)?;

    // Download segments
    let mut download_tasks = JoinSet::new();
    segments.iter().enumerate().for_each(|(i, s)| {
        let storage = storage.clone();
        let work_dir = download_dir.path().join(i.to_string());
        download_tasks.spawn(download_segment(storage, s.id, work_dir));
    });
    let span = info_span!("download_segments");
    match download_tasks
        .join_all()
        .instrument(span)
        .await
        .into_iter()
        .reduce(Result::and)
    {
        None => return Err(anyhow!("No segments downloaded")),
        Some(Err(e)) => return Err(e),
        Some(Ok(())) => {}
    };

    let index = Index::get(&meta.pool, segments[0].index_id).await?;
    let merge_inputs = MergeInputs {
        work_dir: download_dir.path().to_path_buf(),
        segments,
        deletions,
    };

    let work_dir = tempfile::tempdir_in(work_path)?;
    let work_path = work_dir.path().to_path_buf();
    let span = Span::current();
    let index2 = index.clone();
    let merged: Option<NewSegment> = tokio::task::spawn_blocking(move || {
        span.in_scope(|| match index.kind {
            IndexKind::Vector | IndexKind::VectorRelationNode | IndexKind::VectorRelationEdge => VectorIndexer
                .merge(&work_path, index2.config().unwrap(), merge_inputs)
                .map(|x| Some(x.into())),
            IndexKind::Text => TextIndexer
                .merge(&work_path, index2.config().unwrap(), merge_inputs)
                .map(|x| Some(x.into())),
            IndexKind::Paragraph => ParagraphIndexer.merge(&work_path, merge_inputs).map(|x| Some(x.into())),
            IndexKind::Json => nidx_json::JsonIndexer
                .merge(&work_path, merge_inputs)
                .map(|x| Some(x.into())),
            IndexKind::Lpg => nidx_lpg::merge(&work_path, merge_inputs).map(|x| x.map(Into::into)),
            IndexKind::Relation => RelationIndexer
                .merge(&work_path, index2.config().unwrap(), merge_inputs)
                .map(|x| Some(x.into())),
        })
    })
    .await??;

    let output = if let Some(merged) = merged.filter(|m| m.records != 0) {
        // Upload
        let segment = Segment::create(&meta.pool, job.index_id, job.seq, merged.records, merged.index_metadata).await?;
        let size = pack_and_upload(storage, work_dir.path(), segment.id.storage_key()).await?;

        Some((segment, size))
    } else {
        // If segment empty, do not upload/register it
        None
    };

    let mut tx = meta.transaction().await?;
    // A graph deletion or a retry can retire this job while we are uploading.
    // Do not publish a second output for a job that no longer exists.
    if index.kind == IndexKind::Lpg {
        Index::lock_live(&mut tx, index.id).await?;
        sqlx::query("SELECT id FROM merge_jobs WHERE id = $1 FOR UPDATE")
            .bind(job.id)
            .fetch_one(&mut *tx)
            .await?;
    }
    if let Some((segment, size)) = output {
        segment.mark_ready(&mut *tx, size as i64).await?;
    }

    // Delete old segments
    Segment::mark_many_for_deletion(&mut *tx, &segment_ids).await?;

    // Delete task if successful.
    job.finish(&mut *tx).await?;
    tx.commit().await?;

    Index::updated_many(&meta.pool, &[index.id]).await?;

    PER_INDEX_MERGE_TIME
        .get_or_create(&IndexKindLabels::new(index.kind))
        .observe(t.elapsed().as_secs_f64());

    Ok(())
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;
    use uuid::Uuid;

    use super::*;
    use crate::{
        indexer::{delete_resource, index_resource},
        metadata::{IndexConfig, NidxMetadata, Shard},
    };
    use nidx_protos::StringList;
    use nidx_tests::*;
    use nidx_vector::config::{VectorConfig, VectorType};

    #[sqlx::test]
    async fn test_merge_deleted_resource(pool: sqlx::PgPool) -> anyhow::Result<()> {
        let meta = NidxMetadata::new_with_pool(pool).await.unwrap();
        let kbid = Uuid::new_v4();
        let shard = Shard::create(&meta.pool, kbid).await.unwrap();
        let index = Index::create(&meta.pool, shard.id, "text", IndexConfig::new_text())
            .await
            .unwrap();

        let resource = little_prince(shard.id.to_string(), None);
        let resource_id = resource.resource.clone().unwrap().uuid;
        let storage = Arc::new(object_store::memory::InMemory::new());
        index_resource(
            &meta,
            storage.clone(),
            &tempfile::env::temp_dir(),
            &shard.id.to_string(),
            resource,
            1i64.into(),
        )
        .await?;

        let segments = index.segments(&meta.pool).await.unwrap();
        assert_eq!(segments.len(), 1);

        delete_resource(&meta, &shard.id.to_string(), resource_id, 2i64.into()).await?;

        // Run a job to merge the segment
        let output_dir = tempdir()?;
        let job = MergeJob::create(&meta, index.id, &[segments[0].id], 2i64.into(), 0).await?;
        run_job(&meta, &job, storage, output_dir.path()).await?;

        // Results in no segments
        let segments = index.segments(&meta.pool).await.unwrap();
        assert_eq!(segments.len(), 0);

        Ok(())
    }

    /// Regression test for a bug where merging two segments — when the database returns them in
    /// descending ID order (newest ID first) — caused the newest resource's vectors to be
    /// incorrectly deleted. This is because the nidx_vector opener was order sensitive.
    #[sqlx::test]
    async fn test_merge_keeps_new_resource_when_segment_order_is_reversed(pool: sqlx::PgPool) -> anyhow::Result<()> {
        const VECTOR_CONFIG: VectorConfig = VectorConfig::for_paragraphs(VectorType::DenseF32 { dimension: 3 });

        let meta = NidxMetadata::new_with_pool(pool).await?;
        let storage = Arc::new(object_store::memory::InMemory::new());
        let work_dir = tempdir()?;

        let kbid = Uuid::new_v4();
        let shard = Shard::create(&meta.pool, kbid).await?;
        let index = Index::create(&meta.pool, shard.id, "multilingual", VECTOR_CONFIG.into()).await?;

        // Index resource2 FIRST so its segment gets a lower database ID. Postgres tends to return
        // in insertion-order when there is no ORDER BY (might be affected by fragmentation in table)
        let mut resource2 = little_prince(shard.id.to_string(), None);
        let rid2 = resource2.resource.as_ref().unwrap().uuid.clone();
        // Add same-seq deletion for resource2's own field — the atomic update pattern.
        resource2.vector_prefixes_to_delete.insert(
            "multilingual".to_string(),
            StringList {
                items: vec![format!("{rid2}/a/summary")],
            },
        );
        index_resource(
            &meta,
            storage.clone(),
            work_dir.path(),
            &shard.id.to_string(),
            resource2,
            3i64.into(),
        )
        .await?;

        let segments_after_r2 = index.segments(&meta.pool).await?;
        assert_eq!(segments_after_r2.len(), 1);

        // Index resource1 at seq=1
        let resource1 = little_prince(shard.id.to_string(), None);
        index_resource(
            &meta,
            storage.clone(),
            work_dir.path(),
            &shard.id.to_string(),
            resource1,
            1i64.into(),
        )
        .await?;

        let segments_after_r1 = index.segments(&meta.pool).await?;
        assert_eq!(segments_after_r1.len(), 2);

        // Merge both segments together with job.seq = 3
        let live_segments = index.segments(&meta.pool).await?;
        let all_ids: Vec<_> = live_segments.iter().map(|s| s.id).collect();
        let merge_job2 = MergeJob::create(&meta, index.id, &all_ids, 3i64.into(), 0).await?;
        run_job(&meta, &merge_job2, storage.clone(), work_dir.path()).await?;

        let final_segments = index.segments(&meta.pool).await?;
        assert_eq!(final_segments.len(), 1, "merge should produce exactly one segment");

        // Both resources must survive. The bug causes this to be 1 instead of 2.
        assert_eq!(
            final_segments[0].records, 2,
            "merged segment must contain vectors from both resources"
        );

        Ok(())
    }
}
