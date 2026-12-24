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
use std::ops::Deref;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as base64;
use config::{Config, Environment};
use object_store::ClientOptions;
use object_store::aws::AmazonS3Builder;
use object_store::azure::MicrosoftAzureBuilder;
use object_store::limit::LimitStore;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::{DynObjectStore, gcp::GoogleCloudStorageBuilder};
use serde::{Deserialize, Deserializer};

use crate::NidxMetadata;

#[derive(Clone, Deserialize, Debug)]
#[serde(tag = "object_store", rename_all = "lowercase")]
pub enum ObjectStoreKind {
    Memory,
    File {
        file_path: String,
    },
    Gcs {
        bucket: String,
        base64_creds: Option<String>,
        endpoint: Option<String>,
    },
    S3 {
        bucket: String,
        client_id: Option<String>,
        client_secret: Option<String>,
        region_name: String,
        endpoint: Option<String>,
        #[serde(default, deserialize_with = "deserialize_bool")]
        allow_invalid_certificates: Option<bool>,
    },
    Azure {
        container_url: String,
        endpoint: Option<String>,
        account_key: Option<String>,
    },
}

fn deserialize_u64<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    Ok(Some(
        String::deserialize(deserializer)?.parse().expect("Expected a number"),
    ))
}

fn deserialize_bool<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<bool>, D::Error> {
    Ok(Some(
        String::deserialize(deserializer)?.parse().expect("Expected a bool"),
    ))
}

#[derive(Clone, Deserialize, Debug)]
pub struct ObjectStoreConfig {
    #[serde(flatten)]
    kind: ObjectStoreKind,

    #[serde(default, deserialize_with = "deserialize_u64")]
    max_requests: Option<u64>,

    #[serde(default, deserialize_with = "deserialize_u64")]
    timeout: Option<u64>,
}

impl ObjectStoreConfig {
    pub fn client(&self) -> Arc<DynObjectStore> {
        let store: Box<DynObjectStore> = match &self.kind {
            ObjectStoreKind::Gcs {
                bucket,
                base64_creds,
                endpoint,
            } => {
                let mut builder = GoogleCloudStorageBuilder::new().with_bucket_name(bucket.clone());
                match (base64_creds, endpoint) {
                    (Some(creds), _) if !creds.is_empty() => {
                        let service_account_key = base64.decode(creds).unwrap();
                        builder = builder.with_service_account_key(String::from_utf8(service_account_key).unwrap());
                    }
                    (_, Some(endpoint)) => {
                        // Anonymous with local endpoint (for testing)
                        builder = builder.with_service_account_key(
                            format!(r#"{{"gcs_base_url": "{endpoint}", "disable_oauth": true, "private_key":"","private_key_id":"","client_email":""}}"#),
                        );
                    }
                    _ => {}
                };
                if let Some(t) = self.timeout {
                    builder = builder.with_client_options(ClientOptions::new().with_timeout(Duration::from_secs(t)));
                }
                Box::new(builder.build().unwrap())
            }
            ObjectStoreKind::S3 {
                bucket,
                client_id,
                client_secret,
                region_name,
                endpoint,
                allow_invalid_certificates,
            } => {
                let mut builder = AmazonS3Builder::from_env()
                    .with_region(region_name.clone())
                    .with_bucket_name(bucket.clone());
                // Unless client_id and client_secret are specified, the library will try to use the credentials by looking
                // at the standard AWS_WEB_IDENTITY_TOKEN_FILE environment variable
                if let (Some(client_id), Some(client_secret)) = (client_id, client_secret) {
                    builder = builder
                        .with_access_key_id(client_id.clone())
                        .with_secret_access_key(client_secret.clone());
                }
                if endpoint.is_some() {
                    // This is needed for minio compatibility
                    builder = builder.with_endpoint(endpoint.clone().unwrap()).with_allow_http(true);
                }
                if self.timeout.is_some() || allow_invalid_certificates.is_some() {
                    let mut options = ClientOptions::new();
                    if let Some(t) = self.timeout {
                        options = options.with_timeout(Duration::from_secs(t));
                    }
                    if let Some(allow_invalid_certificates) = allow_invalid_certificates {
                        options = options.with_allow_invalid_certificates(*allow_invalid_certificates);
                    }
                    builder = builder.with_client_options(options);
                }
                Box::new(builder.build().unwrap())
            }
            ObjectStoreKind::Azure {
                container_url,
                endpoint,
                account_key,
            } => {
                // Unless account_key is specified, the library takes the credentials from the standard AZURE_*
                // environment variables, such as the AZURE_CLIENT_ID, AZURE_TENANT_ID and AZURE_FEDERATED_TOKEN_FILE
                // that AKS workload identity injects, and falls back to the managed identity of the host
                let mut builder = MicrosoftAzureBuilder::from_env().with_url(container_url);
                if let Some(endpoint) = endpoint {
                    builder = builder.with_endpoint(endpoint.clone());
                    if endpoint.starts_with("http:") {
                        builder = builder.with_allow_http(true);
                    }
                }
                if let Some(account_key) = account_key {
                    builder = builder.with_access_key(account_key);
                }

                Box::new(builder.build().unwrap())
            }
            ObjectStoreKind::File { file_path } => Box::new(LocalFileSystem::new_with_prefix(file_path).unwrap()),
            ObjectStoreKind::Memory => Box::new(InMemory::new()),
        };

        if let Some(max_requests) = self.max_requests {
            Arc::new(LimitStore::new(store, max_requests as usize))
        } else {
            Arc::new(store)
        }
    }
}

fn deserialize_object_store<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Arc<DynObjectStore>, D::Error> {
    let config = ObjectStoreConfig::deserialize(deserializer)?;
    Ok(config.client())
}

#[derive(Clone, Debug, Deserialize)]
pub struct MetadataSettings {
    pub database_url: String,
    #[serde(default)]
    pub disable_migrations: bool,
    /// Max idle time for pooled connections in seconds (empty for default).
    pub idle_timeout_seconds: Option<u64>,
    /// Max lifetime for pooled connections in seconds (empty for default).
    pub max_lifetime_seconds: Option<u64>,
}

#[derive(Clone, Deserialize, Debug)]
pub struct IndexerSettings {
    #[serde(flatten, deserialize_with = "deserialize_object_store")]
    pub object_store: Arc<DynObjectStore>,
    pub nats_server: Option<String>,
}

#[derive(Clone, Deserialize, Debug)]
pub struct StorageSettings {
    #[serde(flatten, deserialize_with = "deserialize_object_store")]
    pub object_store: Arc<DynObjectStore>,
}

// Take a look to the merge scheduler for more details about these settings
#[derive(Clone, Deserialize, Debug)]
#[serde(default)]
pub struct MergeSettings {
    pub max_deletions: usize,
    pub log: LogMergeSettings,
    pub vector: VectorMergeSettings,
}

impl Default for MergeSettings {
    fn default() -> Self {
        Self {
            max_deletions: 500,
            log: Default::default(),
            vector: Default::default(),
        }
    }
}

#[derive(Clone, Deserialize, Debug)]
pub struct LogMergeSettings {
    /// Minimum number of segments needed to perform a merge for an index
    pub min_number_of_segments: usize,

    /// Max number of records for a segment to be in the top bucket, i.e.,
    /// elegible for merge. Once a segment becomes bigger, it won't be merged
    /// anymore
    pub top_bucket_max_records: usize,

    /// Max number of records for a segment to be considered in the bottom
    /// bucket. Segments with fewer records won't be further splitted in buckets
    pub bottom_bucket_threshold: usize,

    /// Log value between buckets. Increasing this number implies more segment
    /// sizes to be grouped in the same merge job.
    pub bucket_size_log: f64,
}

impl Default for LogMergeSettings {
    fn default() -> Self {
        Self {
            min_number_of_segments: 4,
            top_bucket_max_records: 10_000_000,
            bottom_bucket_threshold: 10_000,
            bucket_size_log: 1.0,
        }
    }
}

#[derive(Clone, Deserialize, Debug)]
pub struct VectorMergeSettings {
    /// Maximum records in resulting merged segment
    pub max_segment_size: usize,

    /// Minimum number of segments to consider merging
    pub min_number_of_segments: usize,

    /// Size (in records) below which segments are considered small
    pub small_segment_threshold: usize,
}

impl Default for VectorMergeSettings {
    fn default() -> Self {
        Self {
            min_number_of_segments: 4,
            max_segment_size: 200_000,
            small_segment_threshold: 20_000,
        }
    }
}

#[derive(Clone, Deserialize, Debug, Default)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    #[default]
    Pretty,
    Structured,
}

#[derive(Clone, Deserialize, Debug, Default)]
pub struct SentryConfig {
    pub dsn: String,
    pub environment: String,
}

#[derive(Clone, Deserialize, Debug, Default)]
#[serde(default)]
pub struct TelemetrySettings {
    pub log_format: LogFormat,
    pub otlp_collector_url: Option<String>,
    pub sentry: Option<SentryConfig>,
}

fn default_parallel_index_syncs() -> usize {
    2
}

fn default_metadata_refresh_interval() -> f32 {
    1.0
}

#[derive(Clone, Deserialize, Debug)]
pub struct SearcherSettings {
    #[serde(default = "default_parallel_index_syncs")]
    pub parallel_index_syncs: usize,
    #[serde(default)]
    pub shard_partitioning: ShardPartitioningSettings,
    #[serde(default = "default_metadata_refresh_interval")]
    pub metadata_refresh_interval: f32,
}

#[derive(Clone, Deserialize, Debug)]
pub struct ShardPartitioningSettings {
    pub method: ShardPartitioningMethod,
    pub replicas: usize,
    // only used when method is kubernetes
    #[serde(default)]
    pub kubernetes: KubernetesSettings,
}

impl Default for ShardPartitioningSettings {
    fn default() -> Self {
        Self {
            method: ShardPartitioningMethod::Single,
            replicas: 1,
            kubernetes: KubernetesSettings::default(),
        }
    }
}

#[derive(Clone, Deserialize, Debug)]
#[serde(rename_all = "lowercase")]
pub enum ShardPartitioningMethod {
    Single,
    Kubernetes,
}

impl Default for SearcherSettings {
    fn default() -> Self {
        Self {
            parallel_index_syncs: default_parallel_index_syncs(),
            shard_partitioning: Default::default(),
            metadata_refresh_interval: 1.0,
        }
    }
}

fn default_kubernetes_namespace() -> String {
    "nucliadb".to_string()
}

#[derive(Clone, Deserialize, Debug, Default, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum KubernetesDeployMode {
    #[default]
    Deployment,
    StatefulSet,
}

#[derive(Deserialize, Clone, Debug)]
pub struct KubernetesSettings {
    #[serde(default)]
    pub mode: KubernetesDeployMode,
    #[serde(default = "default_kubernetes_namespace")]
    pub namespace: String,
}

impl Default for KubernetesSettings {
    fn default() -> Self {
        Self {
            mode: KubernetesDeployMode::Deployment,
            namespace: default_kubernetes_namespace(),
        }
    }
}

#[derive(Deserialize, Clone, Debug)]
pub struct AuditSettings {
    pub nats_server: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct EnvSettings {
    /// Connection to the metadata database
    /// Mandatory for all components
    pub metadata: Option<MetadataSettings>,

    /// Indexing configuration, should match nucliadb
    /// Required by indexer and scheduler
    pub indexer: Option<IndexerSettings>,

    /// Storage configuration for our segments
    /// Required by indexer, worker, searcher
    pub storage: Option<StorageSettings>,

    /// Searcher-specific configuration
    pub searcher: Option<SearcherSettings>,

    /// Merge scheduling algorithm configuration
    /// Required by scheduler
    #[serde(default)]
    pub merge: MergeSettings,

    /// Telemetry configuration
    #[serde(default)]
    pub telemetry: TelemetrySettings,

    #[serde(default)]
    pub audit: Option<AuditSettings>,

    /// Work path, used by searcher/indexer/worker to create all local files
    /// If not specified, will work with temporary directories inside /tmp
    pub work_path: Option<PathBuf>,

    /// Path to a UNIX socket to control the nidx process
    pub control_socket: Option<PathBuf>,
}

impl EnvSettings {
    pub fn from_env() -> Self {
        Self::from_config_environment(Environment::default())
    }

    fn from_config_environment(env: Environment) -> Self {
        let config = Config::builder().add_source(env.separator("__")).build().unwrap();
        config.try_deserialize().unwrap()
    }

    pub fn from_map(vars: HashMap<String, String>) -> Self {
        let env = Environment::default().source(Some(vars));
        Self::from_config_environment(env)
    }
}

/// Settings wrapper that holds opens a connection to the database
/// Mainly to avoid blocking on the database while parsing settings
#[derive(Clone)]
pub struct Settings {
    pub metadata: NidxMetadata,
    pub settings: EnvSettings,
}

impl Deref for Settings {
    type Target = EnvSettings;

    fn deref(&self) -> &Self::Target {
        &self.settings
    }
}

impl Settings {
    pub async fn from_env() -> anyhow::Result<Self> {
        Self::from_env_settings(EnvSettings::from_env()).await
    }

    pub async fn from_env_settings(settings: EnvSettings) -> anyhow::Result<Self> {
        let metadata = NidxMetadata::new(settings.metadata.as_ref().expect("DB config required")).await?;
        Ok(Self { metadata, settings })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use serde_json::json;

    use super::*;

    #[test]
    fn test_settings() {
        let env = [
            ("METADATA__DATABASE_URL", "postgresql://localhost"),
            ("INDEXER__OBJECT_STORE", "file"),
            ("INDEXER__FILE_PATH", "/tmp"),
            ("INDEXER__NATS_SERVER", "localhost"),
            ("MERGE__MAX_DELETIONS", "1234"),
        ];
        let settings = EnvSettings::from_map(HashMap::from(env.map(|(k, v)| (k.to_string(), v.to_string()))));
        assert_eq!(&settings.metadata.unwrap().database_url, "postgresql://localhost");
        assert_eq!(settings.indexer.unwrap().nats_server, Some("localhost".to_string()));
        assert_eq!(settings.merge.max_deletions, 1234);
        assert_eq!(
            settings.merge.log.min_number_of_segments,
            LogMergeSettings::default().min_number_of_segments
        );
    }

    #[test]
    fn test_shard_partitioning_settings() {
        let env = [
            ("SEARCHER__SHARD_PARTITIONING__METHOD", "single"),
            ("SEARCHER__SHARD_PARTITIONING__REPLICAS", "1"),
        ];
        let settings = EnvSettings::from_map(HashMap::from(env.map(|(k, v)| (k.to_string(), v.to_string()))));
        let searcher_settings = settings.searcher.unwrap();
        assert!(matches!(
            searcher_settings.shard_partitioning.method,
            ShardPartitioningMethod::Single
        ));
        assert_eq!(searcher_settings.shard_partitioning.replicas, 1);

        let env = [
            ("SEARCHER__SHARD_PARTITIONING__METHOD", "kubernetes"),
            ("SEARCHER__SHARD_PARTITIONING__REPLICAS", "2"),
        ];
        let settings = EnvSettings::from_map(HashMap::from(env.map(|(k, v)| (k.to_string(), v.to_string()))));
        let searcher_settings = settings.searcher.unwrap();
        assert_eq!(searcher_settings.shard_partitioning.replicas, 2);
        assert!(matches!(
            searcher_settings.shard_partitioning.method,
            ShardPartitioningMethod::Kubernetes
        ));
        assert_eq!(searcher_settings.shard_partitioning.kubernetes.namespace, "nucliadb");

        let env = [
            ("SEARCHER__SHARD_PARTITIONING__METHOD", "kubernetes"),
            ("SEARCHER__SHARD_PARTITIONING__REPLICAS", "2"),
            ("SEARCHER__SHARD_PARTITIONING__KUBERNETES__NAMESPACE", "special"),
        ];
        let settings = EnvSettings::from_map(HashMap::from(env.map(|(k, v)| (k.to_string(), v.to_string()))));
        let searcher_settings = settings.searcher.unwrap();
        assert_eq!(searcher_settings.shard_partitioning.replicas, 2);
        assert!(matches!(
            searcher_settings.shard_partitioning.method,
            ShardPartitioningMethod::Kubernetes
        ));
        assert_eq!(searcher_settings.shard_partitioning.kubernetes.namespace, "special");
        assert_eq!(
            searcher_settings.shard_partitioning.kubernetes.mode,
            KubernetesDeployMode::Deployment
        );

        let env = [
            ("SEARCHER__SHARD_PARTITIONING__METHOD", "kubernetes"),
            ("SEARCHER__SHARD_PARTITIONING__REPLICAS", "2"),
            ("SEARCHER__SHARD_PARTITIONING__KUBERNETES__MODE", "statefulset"),
        ];
        let settings = EnvSettings::from_map(HashMap::from(env.map(|(k, v)| (k.to_string(), v.to_string()))));
        let searcher_settings = settings.searcher.unwrap();
        assert_eq!(searcher_settings.shard_partitioning.replicas, 2);
        assert!(matches!(
            searcher_settings.shard_partitioning.method,
            ShardPartitioningMethod::Kubernetes
        ));
        assert_eq!(
            searcher_settings.shard_partitioning.kubernetes.mode,
            KubernetesDeployMode::StatefulSet
        );
    }

    #[test]
    fn test_s3_allow_invalid_certificates_default_is_none() {
        let raw = json!({
            "object_store": "s3",
            "bucket": "bucket",
            "region_name": "us-east-1"
        });
        let config: ObjectStoreConfig = serde_json::from_value(raw).unwrap();

        match config.kind {
            ObjectStoreKind::S3 {
                allow_invalid_certificates,
                ..
            } => {
                assert_eq!(allow_invalid_certificates, None);
            }
            _ => panic!("Expected s3 object store kind"),
        }
    }

    #[test]
    fn test_s3_allow_invalid_certificates_enabled() {
        let raw = json!({
            "object_store": "s3",
            "bucket": "bucket",
            "region_name": "us-east-1",
            "allow_invalid_certificates": "true"
        });
        let config: ObjectStoreConfig = serde_json::from_value(raw).unwrap();

        match config.kind {
            ObjectStoreKind::S3 {
                allow_invalid_certificates,
                ..
            } => {
                assert_eq!(allow_invalid_certificates, Some(true));
            }
            _ => panic!("Expected s3 object store kind"),
        }
    }
}
