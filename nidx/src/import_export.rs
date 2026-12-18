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
    io::{Read, Write},
    path::PathBuf,
    sync::Arc,
};

use anyhow::anyhow;
use futures::TryStreamExt;
use object_store::{DynObjectStore, ObjectStoreExt};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolCopyExt;
use tar::Header;
use tokio::{io::AsyncWriteExt, runtime::Handle};
use tokio_stream::StreamExt;
use tokio_util::{compat::FuturesAsyncReadCompatExt, io::SyncIoBridge};
use uuid::Uuid;

use crate::{
    NidxMetadata,
    metadata::{Index, IndexId, Segment},
};

fn pg_pool(meta: &NidxMetadata) -> anyhow::Result<&sqlx::PgPool> {
    meta.pool
        .as_pg()
        .ok_or_else(|| anyhow!("Shard import/export is only supported with PostgreSQL metadata"))
}

/// Some metadata summary that is useful during import
#[derive(Debug, Serialize, Deserialize)]
struct ExportMetadata {
    shard: Uuid,
    indexes: Vec<IndexId>,
    segment_sizes: Vec<i64>,
}

pub async fn export_shard(
    meta: NidxMetadata,
    storage: Arc<DynObjectStore>,
    shard_id: Uuid,
    index_id: Option<IndexId>,
    writer: impl Write + Send + 'static,
) -> anyhow::Result<()> {
    pg_pool(&meta)?;
    let indexes = if let Some(index_id) = index_id {
        let index = Index::get(&meta.pool, index_id).await?;
        if index.shard_id != shard_id {
            return Err(anyhow!("index_id does not match shard_id in download_shard()"));
        }
        vec![index]
    } else {
        Index::for_shard(&meta.pool, shard_id).await?
    };

    // Once the tar builder is created, we must be careful handling errors so that the
    // if an error occurs we don't write any additional data to `writer` as that can trigger
    // a sync write from a non-blocking tokio thread
    // This also means that this function is not safe if operating on a Write that has
    // a Drop implementation, e.g: BufWriter
    // Using zstd compression since we depend on it anyway (via Tantivy)
    let mut tar = tar::Builder::new(zstd::stream::Encoder::new(writer, 0)?);

    // Export metadata (in the order it needs to be imported)
    let index_ids: Vec<IndexId> = indexes.iter().map(|i| i.id).collect();
    let segments = Segment::in_indexes(&meta.pool, &index_ids).await?;

    let metadata = ExportMetadata {
        shard: shard_id,
        indexes: index_ids.clone(),
        segment_sizes: segments.iter().map(|s| s.size_bytes.unwrap()).collect(),
    };
    let json = serde_json::to_string(&metadata)?;
    tar = tokio::task::spawn_blocking(move || {
        let mut header = Header::new_gnu();
        header.set_mode(0o644);
        header.set_size(json.len() as u64);
        tar.append_data(&mut header, "_meta/export.json", json.as_bytes())?;
        Ok::<_, anyhow::Error>(tar)
    })
    .await??;

    let index_id_str = index_ids
        .iter()
        .map(|i| i.sql().to_string())
        .collect::<Vec<_>>()
        .join(",");

    let query = &format!("SELECT * FROM shards WHERE id = '{shard_id}'");
    tar = archive_query(tar, &meta, query, "shards").await?;

    let query = &format!("SELECT * FROM indexes WHERE id IN ({index_id_str})");
    tar = archive_query(tar, &meta, query, "indexes").await?;

    let query = &format!("SELECT * FROM segments WHERE index_id IN ({index_id_str})");
    tar = archive_query(tar, &meta, query, "segments").await?;

    let query = &format!("SELECT * FROM deletions WHERE index_id IN ({index_id_str})");
    tar = archive_query(tar, &meta, query, "deletions").await?;

    // Export segments
    for segment in segments {
        let download = storage.get(&segment.id.storage_key()).await?;
        let reader = download
            .into_stream()
            .map_err(std::io::Error::from)
            .into_async_read()
            .compat();
        let sync_reader = SyncIoBridge::new(reader);

        tar = tokio::task::spawn_blocking(move || {
            let mut header = Header::new_gnu();
            header.set_mode(0o644);
            header.set_size(segment.size_bytes.unwrap() as u64);
            tar.append_data(&mut header, segment.id.storage_key().to_string(), sync_reader)?;
            Ok::<_, anyhow::Error>(tar)
        })
        .await??;
    }

    tokio::task::spawn_blocking(move || tar.into_inner()?.finish()).await??;

    Ok(())
}

async fn archive_query<W>(
    mut tar: tar::Builder<W>,
    meta: &NidxMetadata,
    query: &str,
    filename: &str,
) -> anyhow::Result<tar::Builder<W>>
where
    W: Write + Send + 'static,
{
    let mut query = pg_pool(meta)?
        .copy_out_raw(&format!("COPY ({query}) TO STDOUT"))
        .await?;

    // Read all the data to a buffer since we need to know the length beforehand
    let mut data = Vec::new();
    while let Some(chunk) = query.next().await {
        data.extend_from_slice(&chunk?);
    }
    let path = format!("_meta/{filename}");
    tokio::task::spawn_blocking(move || {
        let mut header = Header::new_gnu();
        header.set_mode(0o644);
        header.set_size(data.len() as u64);
        tar.append_data(&mut header, &path, &data[..])?;
        Ok::<_, anyhow::Error>(tar)
    })
    .await?
}

pub async fn import_shard(
    meta: NidxMetadata,
    storage: Arc<DynObjectStore>,
    reader: impl Read + Send + 'static,
) -> anyhow::Result<()> {
    pg_pool(&meta)?;
    let mut metadata = None;
    let mut segment_count = 0;
    tokio::task::spawn_blocking(move || {
        let mut tar = tar::Archive::new(zstd::stream::Decoder::new(reader)?);

        for entry in tar.entries()? {
            let mut entry = entry?;
            let path = entry.path()?.into_owned();
            if let Ok(table) = path.strip_prefix("_meta/") {
                if table.as_os_str() == "export.json" {
                    let export_meta: ExportMetadata = serde_json::from_reader(entry)?;
                    println!(
                        "Importing shard {} ({} indexes, {} segments, {} MB)",
                        export_meta.shard,
                        export_meta.indexes.len(),
                        export_meta.segment_sizes.len(),
                        export_meta.segment_sizes.iter().sum::<i64>() / 1_000_000
                    );
                    metadata = Some(export_meta);
                } else {
                    Handle::current().block_on(import_sql(&meta, table.to_str().unwrap(), &mut entry))?;
                }
            } else {
                Handle::current().block_on(import_file(&storage, path, &mut entry))?;
                segment_count += 1;
            }

            // Progress tracking
            if let Some(meta) = &metadata {
                let mut downloaded_bytes = 0;
                let mut total_bytes = 0;
                for (i, b) in meta.segment_sizes.iter().enumerate() {
                    if i < segment_count {
                        downloaded_bytes += b;
                    }
                    total_bytes += b;
                }
                println!(
                    "{:3.0}% Downloaded {}/{} segments ({}/{} MB)",
                    100.0 * downloaded_bytes as f32 / total_bytes as f32,
                    segment_count,
                    meta.segment_sizes.len(),
                    downloaded_bytes / 1_000_000,
                    total_bytes / 1_000_000
                );
            }
        }

        Ok(())
    })
    .await?
}

async fn import_sql(meta: &NidxMetadata, table: &str, mut reader: impl Read) -> anyhow::Result<()> {
    let mut copy = pg_pool(meta)?
        .copy_in_raw(&format!("COPY {table:?} FROM STDIN"))
        .await?;
    let mut buf = [0; 4096];
    while let Ok(read) = reader.read(&mut buf) {
        if read == 0 {
            break;
        };
        copy.send(&buf[..read]).await?;
    }
    copy.finish().await?;

    Ok(())
}

async fn import_file(storage: &Arc<DynObjectStore>, path: PathBuf, mut reader: impl Read) -> anyhow::Result<()> {
    let mut upload =
        object_store::buffered::BufWriter::new(storage.clone(), path.into_os_string().into_string().unwrap().into());

    let mut buf = [0; 4096];
    while let Ok(read) = reader.read(&mut buf) {
        if read == 0 {
            break;
        };
        upload.write_all(&buf[..read]).await?;
    }
    upload.shutdown().await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::sync::Arc;

    use nidx_tests::little_prince;
    use nidx_vector::config::VectorConfig;
    use nidx_vector::config::VectorType;
    use object_store::ObjectStoreExt;

    use sqlx::Postgres;
    use sqlx::testing::TestArgs;
    use sqlx::testing::TestSupport;
    use tempfile::NamedTempFile;
    use uuid::Uuid;

    use crate::import_export::export_shard;
    use crate::import_export::import_shard;
    use crate::indexer::index_resource;
    use crate::metadata::Segment;
    use crate::{
        NidxMetadata,
        metadata::{Index, IndexConfig, Shard},
    };

    const VECTOR_CONFIG: VectorConfig = VectorConfig::for_paragraphs(VectorType::DenseF32 { dimension: 3 });

    #[sqlx::test]
    async fn test_export_and_import(pool_source: sqlx::PgPool) -> anyhow::Result<()> {
        let meta_source = NidxMetadata::new_with_pool(pool_source).await?;

        // Create a shard with indexes
        let kbid = Uuid::new_v4();
        let shard = Shard::create(&meta_source.pool, kbid).await?;
        let mut index_ids = Vec::new();
        index_ids.push(
            Index::create(&meta_source.pool, shard.id, "multilingual", VECTOR_CONFIG.into())
                .await?
                .id,
        );
        index_ids.push(
            Index::create(&meta_source.pool, shard.id, "text", IndexConfig::new_text())
                .await?
                .id,
        );
        index_ids.push(
            Index::create(&meta_source.pool, shard.id, "paragraph", IndexConfig::new_paragraph())
                .await?
                .id,
        );

        let storage_source = Arc::new(object_store::memory::InMemory::new());
        let mut resource = little_prince(kbid.to_string(), None);
        // Add some random deletions to test the import
        resource.paragraphs_to_delete.push("1".to_string());
        index_resource(
            &meta_source,
            storage_source.clone(),
            &tempfile::env::temp_dir(),
            &shard.id.to_string(),
            resource.clone(),
            123i64.into(),
        )
        .await?;

        // Some quick sanity checks to see that we indexed something
        assert_eq!(
            sqlx::query_scalar!("SELECT COUNT(*) AS \"cnt!\" FROM segments WHERE delete_at IS NULL")
                .fetch_one(meta_source.pool.as_pg().unwrap())
                .await?,
            3
        );
        let deletions_count = sqlx::query_scalar!("SELECT COUNT(*) AS \"cnt!\" FROM deletions")
            .fetch_one(meta_source.pool.as_pg().unwrap())
            .await?;
        assert!(deletions_count >= 1, "Expected at least one deletion");

        // Create destination DB
        let config_dest = Postgres::test_context(&TestArgs::new("test_export_and_import_dest")).await?;
        let pool_dest = sqlx::PgPool::connect_with(config_dest.connect_opts).await?;
        let meta_dest = NidxMetadata::new_with_pool(pool_dest).await?;
        let storage_dest = Arc::new(object_store::memory::InMemory::new());

        // Export and import
        let (export_file, export_path) = NamedTempFile::new()?.into_parts();
        export_shard(meta_source, storage_source, shard.id, None, export_file).await?;
        let import_file = File::open(export_path)?;
        import_shard(meta_dest.clone(), storage_dest.clone(), import_file).await?;

        // Check the import
        let shard_dest = Shard::get(&meta_dest.pool, shard.id).await?;
        assert_eq!(shard_dest.kbid, shard.kbid);
        assert_eq!(Index::for_shard(&meta_dest.pool, shard.id).await?.len(), 3);
        let after_deletions_count = sqlx::query_scalar!("SELECT COUNT(*) AS \"cnt!\" FROM deletions")
            .fetch_one(meta_dest.pool.as_pg().unwrap())
            .await?;
        assert_eq!(after_deletions_count, deletions_count);

        let all_segments = Segment::in_indexes(&meta_dest.pool, &index_ids).await?;
        assert_eq!(all_segments.len(), 3);
        for segment in all_segments {
            assert_eq!(
                storage_dest.get(&segment.id.storage_key()).await?.meta.size,
                segment.size_bytes.unwrap() as u64
            );
        }

        Ok(())
    }
}
