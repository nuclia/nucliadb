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
use nidx::Settings;
use nidx::api::grpc::ApiServer;
use nidx::grpc_server::GrpcServer;
use nidx::indexer::process_index_message;
use nidx::metadata::{MetadataDb, Postgres, Sqlite, is_sqlite_url};
use nidx::scheduler::{self, GetAckFloor};
use nidx::searcher::grpc::SearchServer;
use nidx::searcher::shard_selector::ShardSelector;
use nidx::searcher::{SyncStatus, SyncedSearcher};
use nidx::settings::EnvSettings;
use nidx::worker;
use nidx_protos::IndexMessage;
use nidx_protos::prost::*;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicI64;
use tempfile::{TempDir, tempdir};
use tokio::runtime::Runtime;
use tokio::sync::mpsc::{Sender, channel};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
struct SeqSource(Arc<AtomicI64>);

impl GetAckFloor for SeqSource {
    async fn get(&mut self) -> anyhow::Result<i64> {
        let seq = self.0.load(std::sync::atomic::Ordering::Relaxed);
        Ok(seq)
    }

    async fn cleanup(&self) -> anyhow::Result<()> {
        Ok(())
    }
}

enum MetadataBackend {
    Postgres(Settings<Postgres>),
    Sqlite(Settings<Sqlite>),
}

impl MetadataBackend {
    async fn index_message(&self, msg: IndexMessage, seq: i64) -> anyhow::Result<()> {
        match self {
            Self::Postgres(settings) => {
                process_index_message(
                    &settings.metadata,
                    settings.indexer.as_ref().unwrap().object_store.clone(),
                    settings.storage.as_ref().unwrap().object_store.clone(),
                    &tempfile::env::temp_dir(),
                    msg,
                    seq.into(),
                )
                .await
            }
            Self::Sqlite(settings) => {
                process_index_message(
                    &settings.metadata,
                    settings.indexer.as_ref().unwrap().object_store.clone(),
                    settings.storage.as_ref().unwrap().object_store.clone(),
                    &tempfile::env::temp_dir(),
                    msg,
                    seq.into(),
                )
                .await
            }
        }
    }

    async fn close(&self) {
        match self {
            Self::Postgres(settings) => settings.metadata.pool.close().await,
            Self::Sqlite(settings) => settings.metadata.pool.close().await,
        }
    }
}

#[pyclass]
pub struct NidxBinding {
    #[pyo3(get)]
    searcher_port: u16,
    #[pyo3(get)]
    api_port: u16,
    backend: MetadataBackend,
    seq: SeqSource,
    runtime: Option<Runtime>,
    sync_watcher: watch::Receiver<SyncStatus>,
    shutdown: CancellationToken,
    request_sync: Sender<()>,
    _searcher_work_dir: TempDir,
}

#[pymethods]
impl NidxBinding {
    #[new]
    pub fn start(mut settings: HashMap<String, String>) -> PyResult<NidxBinding> {
        settings.insert("INDEXER__NATS_SERVER".to_string(), "".to_string());

        let rt = tokio::runtime::Runtime::new()
            .map_err(|e| PyException::new_err(format!("Error creating Tokio runtime: {e}")))?;
        let mut binding = rt
            .block_on(NidxBinding::new(settings))
            .map_err(|e| PyException::new_err(format!("Error starting nidx: {e:#}")))?;
        binding.runtime = Some(rt);
        Ok(binding)
    }

    pub fn index(&mut self, bytes: Vec<u8>) -> PyResult<i64> {
        let rt = self
            .runtime
            .as_ref()
            .ok_or_else(|| PyException::new_err("NidxBinding is already closed"))?;
        let msg = IndexMessage::decode(&bytes[..])
            .map_err(|e| PyException::new_err(format!("Error decoding IndexMessage: {e}")))?;

        let seq = self.seq.0.load(std::sync::atomic::Ordering::Relaxed);
        let result = rt.block_on(self.backend.index_message(msg, seq));

        // Always increment seq, even on failure
        self.seq.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        result.map_err(|e| PyException::new_err(format!("Error indexing {e}")))?;
        let _ = self.request_sync.try_send(());

        Ok(seq)
    }

    /// Wait for the searcher to be synced. Used in nucliadb tests and embedded mode.
    pub fn wait_for_sync(&mut self) -> PyResult<()> {
        let rt = self
            .runtime
            .as_ref()
            .ok_or_else(|| PyException::new_err("NidxBinding is already closed"))?;
        rt.block_on(async {
            // Wait for any in-flight sync cycle to settle, then trigger and wait for a fresh cycle
            // so all prior writes are guaranteed to be visible.
            self.sync_watcher
                .wait_for(|s| matches!(s, SyncStatus::Synced))
                .await
                .map_err(|e| PyException::new_err(format!("Sync watcher closed: {e}")))?;
            let _ = self.request_sync.try_send(());
            self.sync_watcher
                .wait_for(|s| matches!(s, SyncStatus::Syncing))
                .await
                .map_err(|e| PyException::new_err(format!("Sync watcher closed: {e}")))?;
            self.sync_watcher
                .wait_for(|s| matches!(s, SyncStatus::Synced))
                .await
                .map_err(|e| PyException::new_err(format!("Sync watcher closed: {e}")))?;
            Ok(())
        })
    }

    /// Stop background tasks, close the metadata database pool, and release ports.
    pub fn close(&mut self) {
        self.shutdown.cancel();
        if let Some(rt) = self.runtime.take() {
            rt.block_on(self.backend.close());
            rt.shutdown_background();
        }
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __exit__(
        &mut self,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_val: Option<&Bound<'_, PyAny>>,
        _exc_tb: Option<&Bound<'_, PyAny>>,
    ) {
        self.close();
    }
}

impl Drop for NidxBinding {
    fn drop(&mut self) {
        self.close();
    }
}

impl NidxBinding {
    pub async fn new(binding_settings: HashMap<String, String>) -> anyhow::Result<Self> {
        let env_settings = EnvSettings::try_from_map(binding_settings)?;
        let use_sqlite = env_settings
            .metadata
            .as_ref()
            .is_some_and(|m| is_sqlite_url(&m.database_url));

        // We are setting the global subscriber, so it will only take the settings (RUST_LOG) of the first initialization
        let _ = tracing_subscriber::fmt::try_init();

        if use_sqlite {
            let settings = Settings::<Sqlite>::from_env_settings(env_settings).await?;
            Self::start_components(settings, MetadataBackend::Sqlite).await
        } else {
            let settings = Settings::<Postgres>::from_env_settings(env_settings).await?;
            Self::start_components(settings, MetadataBackend::Postgres).await
        }
    }

    async fn start_components<DB: MetadataDb>(
        settings: Settings<DB>,
        wrap_backend: impl FnOnce(Settings<DB>) -> MetadataBackend,
    ) -> anyhow::Result<Self> {
        let storage = settings
            .storage
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Storage settings required"))?
            .object_store
            .clone();
        settings
            .indexer
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Indexer settings required"))?;

        let shutdown = CancellationToken::new();

        // API server
        let api_service = ApiServer::new(&settings).into_router();
        let api_server = GrpcServer::new("localhost:0").await?;
        let api_port = api_server.port()?;
        tokio::task::spawn(api_server.serve(api_service, shutdown.clone()));

        // Searcher API
        let (request_sync, sync_requested) = channel(2);
        let searcher_work_dir = tempdir()?;
        let (sync_reporter, sync_watcher) = watch::channel(SyncStatus::Syncing);
        let searcher = SyncedSearcher::new(settings.metadata.clone(), searcher_work_dir.path());
        let searcher_api = SearchServer::new(searcher.index_cache(), ShardSelector::new_single());
        let searcher_server = GrpcServer::new("localhost:0").await?;
        let searcher_port = searcher_server.port()?;
        tokio::task::spawn(searcher_server.serve(searcher_api.into_router(), shutdown.clone()));
        let settings_copy = settings.clone();
        let storage_copy = storage.clone();
        let shutdown2 = shutdown.clone();
        tokio::task::spawn(async move {
            searcher
                .run(
                    storage_copy,
                    settings_copy.searcher.clone().unwrap_or_default(),
                    shutdown2,
                    ShardSelector::new_single(),
                    Some(sync_reporter),
                    Some(sync_requested),
                )
                .await
        });

        // Scheduler
        let seq = SeqSource(Arc::new(AtomicI64::new(settings.metadata.max_seq().await? + 1i64)));
        let scheduler_shutdown = shutdown.clone();
        let scheduler_meta = settings.metadata.clone();
        let scheduler_settings = settings.clone();
        let scheduler_seq = seq.clone();
        tokio::task::spawn(async move {
            tokio::select! {
                _ = scheduler::run_tasks(scheduler_meta, storage, scheduler_settings, scheduler_seq) => {},
                _ = scheduler_shutdown.cancelled() => {},
            }
        });

        // Worker
        let settings_copy = settings.clone();
        tokio::task::spawn(worker::run(settings_copy, shutdown.clone()));

        Ok(NidxBinding {
            searcher_port,
            api_port,
            backend: wrap_backend(settings),
            seq,
            runtime: None,
            sync_watcher,
            shutdown,
            request_sync,
            _searcher_work_dir: searcher_work_dir,
        })
    }
}

/// A Python module implemented in Rust.
#[pymodule]
fn nidx_binding(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<NidxBinding>()?;
    Ok(())
}
