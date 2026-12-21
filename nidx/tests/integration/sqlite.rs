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
use std::path::Path;
use std::sync::Arc;

use nidx::api::grpc::ApiServer;
use nidx::grpc_server::GrpcServer;
use nidx::indexer::{delete_resource, index_resource};
use nidx::metadata::{Index, MergeJob, Segment, Sqlite};
use nidx::scheduler::{purge_deletions, purge_segments};
use nidx::searcher::grpc::SearchServer;
use nidx::searcher::shard_selector::ShardSelector;
use nidx::searcher::{SyncStatus, SyncedSearcher};
use nidx::settings::{EnvSettings, IndexerSettings, MetadataSettings, SearcherSettings, StorageSettings};
use nidx::worker;
use nidx::{NidxMetadata, Settings};
use nidx_protos::nidx::nidx_api_client::NidxApiClient;
use nidx_protos::nidx::nidx_searcher_client::NidxSearcherClient;
use nidx_protos::{
    ExtractedTextsRequest, NewShardRequest, SearchRequest, VectorIndexConfig, VectorSimilarity, VectorType,
    extracted_texts_request,
};
use nidx_tests::little_prince;
use object_store::local::LocalFileSystem;
use tempfile::tempdir;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;
use uuid::Uuid;

struct SqliteInstance {
    api_client: NidxApiClient<Channel>,
    searcher_client: NidxSearcherClient<Channel>,
    settings: Settings<Sqlite>,
    shutdown: CancellationToken,
    sync_watcher: watch::Receiver<SyncStatus>,
    request_sync: mpsc::Sender<()>,
    _work_dir: tempfile::TempDir,
}

impl SqliteInstance {
    async fn start(data_dir: &Path) -> anyhow::Result<Self> {
        let db_path = data_dir.join("nidx.db");
        let segments_dir = data_dir.join("segments");
        std::fs::create_dir_all(&segments_dir)?;
        let storage: Arc<object_store::DynObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(&segments_dir)?);

        let metadata_settings = MetadataSettings {
            database_url: format!("sqlite://{}", db_path.display()),
            disable_migrations: false,
            idle_timeout_seconds: None,
            max_lifetime_seconds: None,
        };
        let metadata = NidxMetadata::<Sqlite>::new(&metadata_settings).await?;
        let settings = Settings {
            metadata,
            settings: EnvSettings {
                metadata: Some(metadata_settings),
                indexer: Some(IndexerSettings {
                    object_store: Arc::clone(&storage),
                    nats_server: None,
                }),
                storage: Some(StorageSettings {
                    object_store: Arc::clone(&storage),
                }),
                searcher: Some(SearcherSettings {
                    metadata_refresh_interval: 0.1,
                    ..Default::default()
                }),
                merge: Default::default(),
                telemetry: Default::default(),
                audit: None,
                work_path: None,
                control_socket: None,
            },
        };

        let shutdown = CancellationToken::new();

        let api_server = GrpcServer::new("localhost:0").await?;
        let api_port = api_server.port()?;
        tokio::spawn(api_server.serve(ApiServer::new(&settings).into_router(), shutdown.clone()));

        let work_dir = tempdir()?;
        let (request_sync, sync_requested) = mpsc::channel(2);
        let (sync_reporter, sync_watcher) = watch::channel(SyncStatus::Syncing);
        let searcher = SyncedSearcher::new(settings.metadata.clone(), work_dir.path());
        let searcher_server = GrpcServer::new("localhost:0").await?;
        let searcher_port = searcher_server.port()?;
        tokio::spawn(searcher_server.serve(
            SearchServer::new(searcher.index_cache(), ShardSelector::new_single()).into_router(),
            shutdown.clone(),
        ));
        let storage_copy = Arc::clone(&storage);
        let searcher_settings = settings.searcher.clone().unwrap_or_default();
        let shutdown_copy = shutdown.clone();
        tokio::spawn(async move {
            searcher
                .run(
                    storage_copy,
                    searcher_settings,
                    shutdown_copy,
                    ShardSelector::new_single(),
                    Some(sync_reporter),
                    Some(sync_requested),
                )
                .await
        });

        let api_client = NidxApiClient::connect(format!("http://localhost:{api_port}")).await?;
        let searcher_client = NidxSearcherClient::connect(format!("http://localhost:{searcher_port}")).await?;

        Ok(Self {
            api_client,
            searcher_client,
            settings,
            shutdown,
            sync_watcher,
            request_sync,
            _work_dir: work_dir,
        })
    }

    async fn wait_sync(&mut self) -> anyhow::Result<()> {
        self.sync_watcher.wait_for(|s| matches!(s, SyncStatus::Synced)).await?;
        let _ = self.request_sync.try_send(());
        self.sync_watcher.wait_for(|s| matches!(s, SyncStatus::Syncing)).await?;
        self.sync_watcher.wait_for(|s| matches!(s, SyncStatus::Synced)).await?;
        Ok(())
    }

    async fn shutdown(self) {
        self.shutdown.cancel();
        self.settings.metadata.pool.close().await;
    }
}

#[tokio::test]
async fn test_sqlite_end_to_end_index_merge_search_and_restart() -> anyhow::Result<()> {
    let data_dir = tempdir()?;
    let mut instance = SqliteInstance::start(data_dir.path()).await?;

    // Create a shard via gRPC API
    let kbid = Uuid::new_v4();
    let shard_id = instance
        .api_client
        .new_shard(NewShardRequest {
            kbid: kbid.to_string(),
            vectorsets_configs: HashMap::from([(
                "default".to_string(),
                VectorIndexConfig {
                    similarity: VectorSimilarity::Dot.into(),
                    normalize_vectors: true,
                    vector_type: VectorType::DenseF32.into(),
                    vector_dimension: Some(3),
                },
            )]),
            ..Default::default()
        })
        .await?
        .into_inner()
        .id;

    let storage = instance.settings.storage.as_ref().unwrap().object_store.clone();

    // Index 2 documents so segments can be merged
    let doc1 = little_prince(&shard_id, Some(&["default"]));
    let doc1_uuid = doc1.resource.as_ref().unwrap().uuid.clone();
    let doc2 = little_prince(&shard_id, Some(&["default"]));
    let doc2_uuid = doc2.resource.as_ref().unwrap().uuid.clone();

    index_resource(
        &instance.settings.metadata,
        Arc::clone(&storage),
        &tempfile::env::temp_dir(),
        &shard_id,
        doc1,
        1i64.into(),
    )
    .await?;
    index_resource(
        &instance.settings.metadata,
        Arc::clone(&storage),
        &tempfile::env::temp_dir(),
        &shard_id,
        doc2,
        2i64.into(),
    )
    .await?;

    // Delete doc2 and run a merge job on each index to exercise worker + purge on SQLite
    delete_resource(&instance.settings.metadata, &shard_id, doc2_uuid, 3i64.into()).await?;

    let indexes = Index::for_shard(&instance.settings.metadata.pool, Uuid::parse_str(&shard_id)?).await?;
    for index in &indexes {
        let segments = Segment::in_index(&instance.settings.metadata.pool, index.id).await?;
        if segments.len() >= 2 {
            let seg_ids: Vec<_> = segments.iter().map(|s| s.id).collect();
            let job = MergeJob::create(&instance.settings.metadata, index.id, &seg_ids, 3i64.into(), 1).await?;
            let taken = MergeJob::take(&instance.settings.metadata.pool).await?.unwrap();
            assert_eq!(taken.id, job.id);
            worker::run_job(
                &instance.settings.metadata,
                &taken,
                Arc::clone(&storage),
                &tempfile::env::temp_dir(),
            )
            .await?;
        }
    }
    purge_deletions(&instance.settings.metadata, 3).await?;
    purge_segments(&instance.settings.metadata, &storage).await?;

    instance.wait_sync().await?;

    // Verify keyword search, vector search, and ExtractedTexts before and after restart
    for phase in ["before_restart", "after_restart"] {
        let kw_resp = instance
            .searcher_client
            .search(SearchRequest {
                shard_ids: vec![shard_id.clone()],
                body: "prince".to_string(),
                paragraph: true,
                document: true,
                result_per_page: 10,
                ..Default::default()
            })
            .await?
            .into_inner();
        let paragraphs = &kw_resp.paragraph.as_ref().unwrap().results;
        assert!(!paragraphs.is_empty(), "{phase}: expected keyword paragraph hits");
        assert!(paragraphs.iter().all(|p| p.uuid == doc1_uuid));

        let kw_para = &paragraphs[0];
        let (kw_field_type, kw_field_name) = kw_para.field.trim_start_matches('/').split_once('/').unwrap();
        let kw_texts = instance
            .searcher_client
            .extracted_texts(ExtractedTextsRequest {
                shard_id: shard_id.clone(),
                field_ids: vec![],
                paragraph_ids: vec![extracted_texts_request::ParagraphId {
                    rid: kw_para.uuid.clone(),
                    field_type: kw_field_type.to_string(),
                    field_name: kw_field_name.to_string(),
                    split: None,
                    paragraph_start: kw_para.start as u32,
                    paragraph_end: kw_para.end as u32,
                }],
            })
            .await?
            .into_inner();
        assert_eq!(
            kw_texts.paragraphs.len(),
            1,
            "{phase}: expected 1 keyword extracted text"
        );
        assert!(
            kw_texts
                .paragraphs
                .values()
                .next()
                .unwrap()
                .to_lowercase()
                .contains("prince"),
            "{phase}: unexpected keyword text: {:?}",
            kw_texts.paragraphs
        );

        let vec_resp = instance
            .searcher_client
            .search(SearchRequest {
                shard_ids: vec![shard_id.clone()],
                vectorset: "default".to_string(),
                vector: vec![0.5, 0.5, 0.5],
                result_per_page: 10,
                ..Default::default()
            })
            .await?
            .into_inner();
        let docs = &vec_resp.vector.as_ref().unwrap().documents;
        assert_eq!(docs.len(), 1, "{phase}: expected 1 vector hit");
        let vec_doc_id = &docs[0].doc_id.as_ref().unwrap().id;
        assert!(vec_doc_id.starts_with(&doc1_uuid));

        // Format: {rid}/{field_type}/{field_name}/{start}-{end}
        let parts: Vec<&str> = vec_doc_id.split('/').collect();
        let (start_s, end_s) = parts[3].split_once('-').unwrap();
        let vec_texts = instance
            .searcher_client
            .extracted_texts(ExtractedTextsRequest {
                shard_id: shard_id.clone(),
                field_ids: vec![],
                paragraph_ids: vec![extracted_texts_request::ParagraphId {
                    rid: parts[0].to_string(),
                    field_type: parts[1].to_string(),
                    field_name: parts[2].to_string(),
                    split: None,
                    paragraph_start: start_s.parse()?,
                    paragraph_end: end_s.parse()?,
                }],
            })
            .await?
            .into_inner();
        assert_eq!(
            vec_texts.paragraphs.len(),
            1,
            "{phase}: expected 1 vector extracted text"
        );
        assert!(
            vec_texts.paragraphs.values().next().unwrap().contains("young prince"),
            "{phase}: unexpected vector text: {:?}",
            vec_texts.paragraphs
        );

        if phase == "before_restart" {
            instance.shutdown().await;
            instance = SqliteInstance::start(data_dir.path()).await?;
            instance.wait_sync().await?;
        }
    }

    instance.shutdown().await;
    Ok(())
}
