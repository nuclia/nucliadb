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

use futures::TryStreamExt as _;
use k8s_openapi::api::core::v1::Pod;
use std::{
    collections::HashSet,
    future::Future,
    hash::{DefaultHasher, Hash as _, Hasher as _},
    pin::pin,
    sync::Arc,
    time::Duration,
};
use tokio_util::sync::CancellationToken;
use tracing::*;
use uuid::Uuid;

/// Trait for listing the active nodes in a cluster and identifying ourselves
pub trait ListNodes: Send + Sync {
    /// Identities of the active nodes. Shards are assigned to nodes based on these, so
    /// they must be consistent across all nodes and include `this_node`.
    fn list_nodes(&self) -> Vec<String>;
    /// Identity of this node, as it appears in `list_nodes`
    fn this_node(&self) -> String;
    /// Address (host:port) to connect to a node, or `None` if it's no longer available
    fn node_address(&self, node: &str) -> Option<String> {
        Some(node.to_string())
    }
}

/// Implementation of `ListNodes` for single node clusters, e.g: standalone/binding
#[derive(Clone)]
pub struct SingleNodeCluster;
impl ListNodes for SingleNodeCluster {
    fn list_nodes(&self) -> Vec<String> {
        vec![self.this_node()]
    }

    fn this_node(&self) -> String {
        "single".to_string()
    }
}

/// Implementation of `ListNodes` for kubernetes clusters using a Deployment
#[derive(Clone)]
pub struct KubernetesCluster {
    pods: kube::runtime::reflector::store::Store<Pod>,
    my_address: String,
}

impl KubernetesCluster {
    pub async fn new_cluster_and_task(
        namespace: String,
        shutdown: CancellationToken,
    ) -> anyhow::Result<(Self, impl Future<Output = anyhow::Result<()>>)> {
        let my_address = Self::pod_address(&std::env::var("POD_IP")?);

        // Create a store that keeps an updated view of `nidx-searcher` pods
        let client = kube::Client::try_default().await?;
        let pods: kube::Api<Pod> = kube::Api::namespaced(client, &namespace);
        let watcher_config = kube::runtime::watcher::Config::default().labels("app=nidx-searcher");
        let (store_reader, store_writer) = kube::runtime::reflector::store();
        let stream = kube::runtime::reflector::reflector(store_writer, kube::runtime::watcher(pods, watcher_config));

        let task_reader = store_reader.clone();
        let task = async move {
            // Read the stream continuously in order to keep the store updated
            let mut stream = pin!(stream);
            let mut prev_pods = HashSet::new();
            let mut retries = 0;
            loop {
                tokio::select! {
                    result = stream.try_next() => {
                        if let Err(e) = result {
                            warn!(?e, "Error updating kubernetes cluster");
                            if retries > 5 {
                                return Err(e.into())
                            } else {
                                retries += 1;
                                tokio::time::sleep(Duration::from_secs(5)).await;
                                continue;
                            }
                        } else if retries > 0 {
                            retries -= 1;
                        }
                        let new_pods = task_reader
                            .state()
                            .iter()
                            .filter(|pod| Self::pod_ready(pod))
                            .filter_map(|pod| pod.status.as_ref().map(|s| s.pod_ip.as_ref().map(Self::pod_address)))
                            .flatten()
                            .collect();
                        if new_pods != prev_pods {
                            info!(?prev_pods, ?new_pods, "Kubernetes detected cluster topology change");
                            prev_pods = new_pods;
                        }
                    }
                    _ = shutdown.cancelled() => { return Ok(()) }
                }
            }
        };

        Ok((
            Self {
                pods: store_reader,
                my_address,
            },
            task,
        ))
    }

    fn pod_ready(p: &Pod) -> bool {
        if p.metadata.deletion_timestamp.is_some() {
            // Pod is terminating
            return false;
        }
        let Some(status) = p.status.as_ref() else {
            // Pod doesn't have status
            return false;
        };
        if status.phase.as_deref() != Some("Running") {
            // Pod is not running
            return false;
        }
        let Some(container_statuses) = status.container_statuses.as_ref() else {
            // Pod doesn't have container status
            return false;
        };
        if container_statuses.iter().any(|cs| !cs.ready) {
            // Any container is not ready
            return false;
        }
        // Any condition exists and says it's not ready
        if let Some(conds) = &p.status.as_ref().unwrap().conditions
            && conds.iter().any(|c| c.type_ == "Ready" && c.status == "False")
        {
            return false;
        }

        true
    }

    fn pod_address(ip: &String) -> String {
        format!("{ip}:10001")
    }

    pub async fn wait_until_ready(&self) -> anyhow::Result<()> {
        Ok(self.pods.wait_until_ready().await?)
    }
}

impl ListNodes for KubernetesCluster {
    fn list_nodes(&self) -> Vec<String> {
        let mut ready_pods: Vec<_> = self
            .pods
            .state()
            .iter()
            .filter(|pod| Self::pod_ready(pod))
            .filter_map(|pod| pod.status.as_ref().map(|s| s.pod_ip.as_ref().map(Self::pod_address)))
            .flatten()
            .collect();

        // Always include ourselves, even if we are not ready
        if !ready_pods.contains(&self.my_address) {
            ready_pods.push(self.my_address.clone());
        }

        ready_pods
    }

    fn this_node(&self) -> String {
        self.my_address.clone()
    }
}

/// Implementation of `ListNodes` for kubernetes clusters using a StatefulSet
///
/// Nodes are identified by pod name, which is stable across restarts, so a pod keeps the
/// same shards when it comes back. The pod IP is only used to connect to them.
#[derive(Clone)]
pub struct StsKubernetesCluster {
    pods: kube::runtime::reflector::store::Store<Pod>,
    my_name: String,
}

impl StsKubernetesCluster {
    pub async fn new_cluster_and_task(
        namespace: String,
        shutdown: CancellationToken,
    ) -> anyhow::Result<(Self, impl Future<Output = anyhow::Result<()>>)> {
        // In kubernetes, the hostname of a pod is its name
        let my_name = std::env::var("HOSTNAME")?;

        // Create a store that keeps an updated view of `nidx-searcher` pods
        let client = kube::Client::try_default().await?;
        let pods: kube::Api<Pod> = kube::Api::namespaced(client, &namespace);
        let watcher_config = kube::runtime::watcher::Config::default().labels("app=nidx-searcher");
        let (store_reader, store_writer) = kube::runtime::reflector::store();
        let stream = kube::runtime::reflector::reflector(store_writer, kube::runtime::watcher(pods, watcher_config));

        let task_reader = store_reader.clone();
        let task = async move {
            // Read the stream continuously in order to keep the store updated
            let mut stream = pin!(stream);
            let mut prev_pods = HashSet::new();
            let mut retries = 0;
            loop {
                tokio::select! {
                    result = stream.try_next() => {
                        if let Err(e) = result {
                            warn!(?e, "Error updating kubernetes cluster");
                            if retries > 5 {
                                return Err(e.into())
                            } else {
                                retries += 1;
                                tokio::time::sleep(Duration::from_secs(5)).await;
                                continue;
                            }
                        } else if retries > 0 {
                            retries -= 1;
                        }
                        let new_pods = task_reader
                            .state()
                            .iter()
                            .filter(|pod| Self::pod_ready(pod))
                            .filter_map(|pod| pod.metadata.name.clone())
                            .collect();
                        if new_pods != prev_pods {
                            info!(?prev_pods, ?new_pods, "Kubernetes detected cluster topology change");
                            prev_pods = new_pods;
                        }
                    }
                    _ = shutdown.cancelled() => { return Ok(()) }
                }
            }
        };

        Ok((
            Self {
                pods: store_reader,
                my_name,
            },
            task,
        ))
    }

    fn pod_ready(p: &Pod) -> bool {
        if p.metadata.deletion_timestamp.is_some() {
            // Pod is terminating
            return false;
        }
        let Some(status) = p.status.as_ref() else {
            // Pod doesn't have status
            return false;
        };
        if status.phase.as_deref() != Some("Running") {
            // Pod is not running
            return false;
        }
        let Some(container_statuses) = status.container_statuses.as_ref() else {
            // Pod doesn't have container status
            return false;
        };
        if container_statuses.iter().any(|cs| !cs.ready) {
            // Any container is not ready
            return false;
        }
        // Any condition exists and says it's not ready
        if let Some(conds) = &p.status.as_ref().unwrap().conditions
            && conds.iter().any(|c| c.type_ == "Ready" && c.status == "False")
        {
            return false;
        }

        true
    }

    fn pod_address(ip: &String) -> String {
        format!("{ip}:10001")
    }

    pub async fn wait_until_ready(&self) -> anyhow::Result<()> {
        Ok(self.pods.wait_until_ready().await?)
    }
}

impl ListNodes for StsKubernetesCluster {
    fn list_nodes(&self) -> Vec<String> {
        let mut ready_pods: Vec<_> = self
            .pods
            .state()
            .iter()
            .filter(|pod| Self::pod_ready(pod))
            .filter_map(|pod| pod.metadata.name.clone())
            .collect();

        // Always include ourselves, even if we are not ready
        if !ready_pods.contains(&self.my_name) {
            ready_pods.push(self.my_name.clone());
        }

        ready_pods
    }

    fn this_node(&self) -> String {
        self.my_name.clone()
    }

    fn node_address(&self, node: &str) -> Option<String> {
        self.pods
            .state()
            .iter()
            .find(|pod| pod.metadata.name.as_deref() == Some(node))
            .and_then(|pod| pod.status.as_ref()?.pod_ip.as_ref().map(Self::pod_address))
    }
}

/// Helper to sort (shard, node) pairs based on rendezvous hashing score
#[derive(Hash)]
struct Scored<'a>(&'a Uuid, &'a String);
impl Scored<'_> {
    fn score(&self) -> u64 {
        let mut s = DefaultHasher::new();
        self.hash(&mut s);
        s.finish()
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub enum SearcherNode {
    This,
    Remote(String),
}

/// Tool to select which shards should be present in this node
pub struct ShardSelector {
    nodes: Arc<dyn ListNodes>,
    num_replicas: usize,
}

impl ShardSelector {
    pub fn new(nodes: Arc<dyn ListNodes>, num_replicas: usize) -> Self {
        Self { nodes, num_replicas }
    }

    pub fn new_single() -> Self {
        Self {
            nodes: Arc::new(SingleNodeCluster),
            num_replicas: 1,
        }
    }

    /// List the shards that should be stored in this node
    pub fn select_shards(&self, all_shards: Vec<Uuid>) -> Vec<Uuid> {
        let this_node = self.nodes.this_node();
        let nodes = self.nodes.list_nodes();
        all_shards
            .into_iter()
            .filter(move |shard| self._nodes_for_shard(nodes.clone(), shard).contains(&this_node))
            .collect()
    }

    /// List the nodes that contain a shard in order of preference.
    /// This way we preferentially send all requests for a shard to the same node to improve caching.
    pub fn nodes_for_shard(&self, shard: &Uuid) -> Vec<SearcherNode> {
        let nodes = self._nodes_for_shard(self.nodes.list_nodes(), shard);

        nodes
            .into_iter()
            .filter_map(|n| {
                if n == self.nodes.this_node() {
                    Some(SearcherNode::This)
                } else {
                    self.nodes.node_address(&n).map(SearcherNode::Remote)
                }
            })
            .collect()
    }

    fn _nodes_for_shard(&self, mut nodes: Vec<String>, shard: &Uuid) -> Vec<String> {
        nodes.sort_by_cached_key(|s| Scored(shard, s).score());
        nodes.truncate(self.num_replicas);

        nodes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use k8s_openapi::api::core::v1::{ContainerStatus, PodStatus};
    use kube::runtime::{reflector, watcher};

    fn pod(name: &str, ip: &str, ready: bool) -> Pod {
        let mut pod = Pod::default();
        pod.metadata.name = Some(name.to_string());
        pod.metadata.namespace = Some("nucliadb".to_string());
        pod.status = Some(PodStatus {
            phase: Some("Running".to_string()),
            pod_ip: Some(ip.to_string()),
            container_statuses: Some(vec![ContainerStatus {
                ready,
                ..Default::default()
            }]),
            ..Default::default()
        });
        pod
    }

    /// The view that `my_name` has of a cluster with these pods
    fn sts_cluster(my_name: &str, pods: &[Pod]) -> Arc<StsKubernetesCluster> {
        let (store, mut writer) = reflector::store();
        for pod in pods {
            writer.apply_watcher_event(&watcher::Event::Apply(pod.clone()));
        }
        Arc::new(StsKubernetesCluster {
            pods: store,
            my_name: my_name.to_string(),
        })
    }

    #[test]
    fn test_sts_node_is_listed_once() {
        for ready in [false, true] {
            let cluster = sts_cluster(
                "nidx-searcher-0",
                &[
                    pod("nidx-searcher-0", "10.0.0.1", ready),
                    pod("nidx-searcher-1", "10.0.0.2", true),
                ],
            );
            let mut nodes = cluster.list_nodes();
            nodes.sort();
            assert_eq!(nodes, vec!["nidx-searcher-0", "nidx-searcher-1"]);
            assert!(nodes.contains(&cluster.this_node()));
        }
    }

    #[test]
    fn test_sts_all_replicas_are_assigned() {
        let pods = [
            pod("nidx-searcher-0", "10.0.0.1", true),
            pod("nidx-searcher-1", "10.0.0.2", true),
            pod("nidx-searcher-2", "10.0.0.3", true),
        ];
        let shards: Vec<_> = (0..100).map(|_| Uuid::new_v4()).collect();

        for (num_pods, num_replicas) in [(2, 2), (3, 2)] {
            let pods = &pods[..num_pods];
            let assigned: usize = pods
                .iter()
                .map(|p| {
                    let cluster = sts_cluster(p.metadata.name.as_ref().unwrap(), pods);
                    ShardSelector::new(cluster, num_replicas)
                        .select_shards(shards.clone())
                        .len()
                })
                .sum();
            assert_eq!(assigned, shards.len() * num_replicas);
        }
    }

    #[test]
    fn test_sts_assignment_survives_ip_change() {
        let shards: Vec<_> = (0..100).map(|_| Uuid::new_v4()).collect();
        let select = |ip: &str| {
            let cluster = sts_cluster(
                "nidx-searcher-0",
                &[
                    pod("nidx-searcher-0", ip, true),
                    pod("nidx-searcher-1", "10.0.0.2", true),
                    pod("nidx-searcher-2", "10.0.0.3", true),
                ],
            );
            ShardSelector::new(cluster, 2).select_shards(shards.clone())
        };
        assert_eq!(select("10.0.0.1"), select("10.0.0.9"));
    }

    #[test]
    fn test_sts_remote_nodes_use_pod_ip() {
        let cluster = sts_cluster(
            "nidx-searcher-0",
            &[
                pod("nidx-searcher-0", "10.0.0.1", true),
                pod("nidx-searcher-1", "10.0.0.2", true),
            ],
        );
        let nodes = ShardSelector::new(cluster, 2).nodes_for_shard(&Uuid::new_v4());
        assert_eq!(nodes.len(), 2);
        assert!(nodes.contains(&SearcherNode::This));
        assert!(nodes.contains(&SearcherNode::Remote("10.0.0.2:10001".to_string())));
    }
}
