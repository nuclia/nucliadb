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
use std::fmt::Debug;
use std::{pin::Pin, sync::Arc};

use futures::Stream;
use nidx_protos::nidx::nidx_searcher_client::NidxSearcherClient;
use nidx_protos::nidx::nidx_searcher_server::{NidxSearcher, NidxSearcherServer};
use nidx_protos::*;
use tokio::sync::RwLock;
use tokio::task::JoinSet;
use tonic::Code;
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;
use tonic::{Request, Response, Result, Status, service::Routes};
use tracing::field::Empty;
use uuid::Uuid;

use crate::errors::{NidxError, NidxResult};
use crate::searcher::shard_merge::{Limit, OrderBy};
use crate::searcher::shard_selector::SearcherNode;

use super::shard_selector::ShardSelector;
use super::streams;
use super::{index_cache::IndexCache, shard_lpg, shard_merge, shard_search, shard_suggest, shard_text};
use tracing::*;

/// When this header is set, we only try to serve the request from the local node
const HEADER_LOCAL_ONLY: &str = "nidx-local-only";

#[derive(Clone)]
struct TelemetryInterceptor;
#[cfg(feature = "telemetry")]
impl Interceptor for TelemetryInterceptor {
    fn call(&mut self, request: tonic::Request<()>) -> std::result::Result<tonic::Request<()>, Status> {
        crate::telemetry::middleware::add_telemetry_headers(request)
    }
}
#[cfg(not(feature = "telemetry"))]
impl Interceptor for TelemetryInterceptor {
    fn call(&mut self, request: tonic::Request<()>) -> std::result::Result<tonic::Request<()>, Status> {
        Ok(request)
    }
}

type SearcherClient = NidxSearcherClient<InterceptedService<Channel, TelemetryInterceptor>>;

pub struct SearchServer {
    index_cache: Arc<IndexCache>,
    shard_selector: ShardSelector,
    clients: Arc<RwLock<HashMap<String, SearcherClient>>>,
}

impl SearchServer {
    pub fn new(index_cache: Arc<IndexCache>, shard_selector: ShardSelector) -> Self {
        SearchServer {
            index_cache,
            shard_selector,
            clients: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn into_router(self) -> axum::Router {
        Routes::new(NidxSearcherServer::new(self)).into_axum_router()
    }

    async fn get_client(&self, hostname: &String) -> NidxResult<SearcherClient> {
        if let Some(client) = self.clients.read().await.get(hostname) {
            return Ok(client.clone());
        }

        let transport = tonic::transport::Endpoint::new(format!("http://{hostname}"))?
            .connect()
            .await?;
        let client = NidxSearcherClient::with_interceptor(transport, TelemetryInterceptor);
        self.clients.write().await.insert(hostname.clone(), client.clone());
        Ok(client)
    }
}

/// Macro to run a request on a shard, local or remote
macro_rules! shard_request {
    {
        $name:literal,
        $self:ident,
        $request:ident,
        $shard_id:ident,
        LOCAL => $local:expr,
        REMOTE => $remote_method:ident,
        REMOTE_ERROR => $remote_error:expr
        $(, STREAM => $stream_type:ty)?
    } => {{
        let mut errors = Vec::new();
        let local_only = $request.metadata().contains_key(HEADER_LOCAL_ONLY);
        let nodes = if local_only {
            vec![SearcherNode::This]
        } else {
            $self.shard_selector.nodes_for_shard(&$shard_id)
        };
        for node in &nodes {
            debug!(?node, ?$shard_id, concat!("Attempting ", $name));
            let result = match node {
                SearcherNode::This => {
                    $local
                        $(.map(|r| -> $stream_type { Box::pin(futures::stream::iter(r.map(Result::Ok))) }))?
                        .map(Response::new)
                }
                SearcherNode::Remote(hostname) => {
                    match $self.get_client(hostname).await {
                        Ok(mut client) => {
                            let mut request = Request::new($request.get_ref().clone());
                            request.metadata_mut().insert(HEADER_LOCAL_ONLY, "1".parse().unwrap());
                            client.$remote_method(request)
                                .await
                                .map_err($remote_error)
                                $(.map(|response| -> Response<$stream_type> { Response::new(Box::pin(response.into_inner())) }))?
                        },
                        Err(e) => Err(e)
                    }
                }
            };
            match result {
                Ok(response) => return Ok(response),
                Err(e) => {
                    warn!(?node, ?$shard_id, concat!("Error in ", $name, ", trying with next node: {:?}"), e);
                    errors.push(e);
                }
            }
        }

        error!(?errors, ?nodes, ?$shard_id, concat!("Error in ", $name, ", exhausted all availabled nodes"));
        if let Some(reported_error) = errors.pop() {
            return Err(reported_error.into());
        } else {
            return Err(Status::internal("Unknown search error"));
        }
    }};
    {
        $name:literal,
        $self:ident,
        $request:ident,
        $shard_id:ident,
        LOCAL => $local:expr,
        REMOTE => $remote_method:ident
        $(, STREAM => $stream_type:ty)?
    } => {
        shard_request! {
            $name, $self, $request, $shard_id,
            LOCAL => $local,
            REMOTE => $remote_method,
            REMOTE_ERROR => |e: Status| match e.code() {
                tonic::Code::NotFound => NidxError::NotFound,
                _ => NidxError::Unknown(anyhow::Error::from(e)),
            }
            $(, STREAM => $stream_type)?
        }
    };
}

#[tonic::async_trait]
impl NidxSearcher for SearchServer {
    async fn search(&self, request: Request<SearchRequest>) -> Result<Response<SearchResponse>> {
        self.shards_request::<SearchOp>(request).await
    }

    async fn suggest(&self, request: Request<SuggestRequest>) -> Result<Response<SuggestResponse>> {
        self.shards_request::<SuggestOp>(request).await
    }

    async fn graph_search(&self, request: Request<GraphSearchRequest>) -> Result<Response<GraphSearchResponse>> {
        self.shards_request::<GraphSearchOp>(request).await
    }

    async fn extracted_texts(
        &self,
        request: Request<ExtractedTextsRequest>,
    ) -> Result<Response<ExtractedTextsResponse>> {
        let message = request.get_ref();
        let shard_id = Uuid::parse_str(&message.shard_id).map_err(NidxError::from)?;
        shard_request! {
            "extracted_texts",
            self,
            request,
            shard_id,
            LOCAL => shard_text::extracted_texts(Arc::clone(&self.index_cache), message.clone()).await,
            REMOTE => extracted_texts
        }
    }

    async fn lpg_get_records(&self, request: Request<ShardGetRecordsRequest>) -> Result<Response<GetRecordsResponse>> {
        let message = request.get_ref();
        let shard_id = Uuid::parse_str(&message.shard_id).map_err(|_| Status::invalid_argument("invalid shard ID"))?;
        for key in &message.keys {
            crate::lpg::validate_key(key)?;
        }
        shard_request! {
            "lpg_get_records",
            self,
            request,
            shard_id,
            LOCAL => shard_lpg::get_records(Arc::clone(&self.index_cache), message.clone()).await,
            REMOTE => lpg_get_records,
            REMOTE_ERROR => NidxError::GrpcError
        }
    }

    async fn lpg_resolve_records(
        &self,
        request: Request<ShardGetRecordsRequest>,
    ) -> Result<Response<ResolveRecordsResponse>> {
        let message = request.get_ref();
        let shard_id = Uuid::parse_str(&message.shard_id).map_err(|_| Status::invalid_argument("invalid shard ID"))?;
        for key in &message.keys {
            crate::lpg::validate_key(key)?;
        }
        shard_request! {
            "lpg_resolve_records",
            self,
            request,
            shard_id,
            LOCAL => shard_lpg::resolve_records(Arc::clone(&self.index_cache), message.clone()).await.map(|records| {
                ResolveRecordsResponse {
                    records: records.into_iter().map(|(rid, record)| ResolvedLpgRecord {
                        resource_id: rid.simple().to_string(),
                        key: record.key,
                        labels: record.labels,
                        edge_type: record.edge_type,
                    }).collect(),
                }
            }),
            REMOTE => lpg_resolve_records,
            REMOTE_ERROR => NidxError::GrpcError
        }
    }

    async fn lpg_find_records(
        &self,
        request: Request<ShardFindRecordsRequest>,
    ) -> Result<Response<FindRecordsResponse>> {
        let shard_id =
            Uuid::parse_str(&request.get_ref().shard_id).map_err(|_| Status::invalid_argument("invalid shard ID"))?;
        let message = request.get_ref();
        let query = message.query.as_ref().ok_or_else(|| Status::invalid_argument("query required"))?;
        shard_lpg::validate_find(query)?;
        shard_request! {
            "lpg_find_records",
            self,
            request,
            shard_id,
            LOCAL => shard_lpg::find_records(Arc::clone(&self.index_cache), shard_id, query.clone()).await,
            REMOTE => lpg_find_records,
            REMOTE_ERROR => NidxError::GrpcError
        }
    }

    async fn lpg_expand(&self, request: Request<ShardExpandRequest>) -> Result<Response<ExpandResponse>> {
        let shard_id =
            Uuid::parse_str(&request.get_ref().shard_id).map_err(|_| Status::invalid_argument("invalid shard ID"))?;
        let message = request.get_ref();
        let query = message.query.as_ref().ok_or_else(|| Status::invalid_argument("query required"))?;
        crate::lpg::expand_filter(query)?;
        shard_request! {
            "lpg_expand",
            self,
            request,
            shard_id,
            LOCAL => shard_lpg::expand(Arc::clone(&self.index_cache), shard_id, query.clone()).await,
            REMOTE => lpg_expand,
            REMOTE_ERROR => NidxError::GrpcError
        }
    }

    async fn lpg_shortest_path(
        &self,
        request: Request<ShardShortestPathRequest>,
    ) -> Result<Response<ShortestPathResponse>> {
        let shard_id =
            Uuid::parse_str(&request.get_ref().shard_id).map_err(|_| Status::invalid_argument("invalid shard ID"))?;
        let message = request.get_ref();
        let query = message.query.as_ref().ok_or_else(|| Status::invalid_argument("query required"))?;
        crate::lpg::validate_shortest_path(query)?;
        shard_request! {
            "lpg_shortest_path",
            self,
            request,
            shard_id,
            LOCAL => shard_lpg::shortest_path(Arc::clone(&self.index_cache), shard_id, query.clone()).await,
            REMOTE => lpg_shortest_path,
            REMOTE_ERROR => NidxError::GrpcError
        }
    }

    async fn lpg_search_chunks(
        &self,
        request: Request<ShardSearchChunksRequest>,
    ) -> Result<Response<SearchChunksResponse>> {
        let shard_id =
            Uuid::parse_str(&request.get_ref().shard_id).map_err(|_| Status::invalid_argument("invalid shard ID"))?;
        let message = request.get_ref();
        let query = message.query.as_ref().ok_or_else(|| Status::invalid_argument("query required"))?;
        crate::lpg::validate_search(query)?;
        shard_request! {
            "lpg_search_chunks",
            self,
            request,
            shard_id,
            LOCAL => shard_lpg::search_chunks(Arc::clone(&self.index_cache), shard_id, query.clone()).await,
            REMOTE => lpg_search_chunks,
            REMOTE_ERROR => NidxError::GrpcError
        }
    }

    type ParagraphsStream = Pin<Box<dyn Stream<Item = Result<ParagraphItem, Status>> + Send>>;
    async fn paragraphs(&self, request: Request<StreamRequest>) -> Result<Response<Self::ParagraphsStream>> {
        let message = request.get_ref();
        let Some(shard) = &message.shard_id else {
            return Err(NidxError::invalid("Uuid is required").into());
        };
        let shard_id = Uuid::parse_str(&shard.id).map_err(NidxError::from)?;
        shard_request! {
            "paragraphs",
            self,
            request,
            shard_id,
            LOCAL => streams::paragraph_iterator(Arc::clone(&self.index_cache), message.clone()).await,
            REMOTE => paragraphs,
            STREAM => Self::ParagraphsStream
        }
    }

    type DocumentsStream = Pin<Box<dyn Stream<Item = Result<DocumentItem, Status>> + Send>>;
    async fn documents(&self, request: Request<StreamRequest>) -> Result<Response<Self::DocumentsStream>> {
        let message = request.get_ref();
        let Some(shard) = &message.shard_id else {
            return Err(NidxError::invalid("Uuid is required").into());
        };
        let shard_id = Uuid::parse_str(&shard.id).map_err(NidxError::from)?;
        shard_request! {
            "documents",
            self,
            request,
            shard_id,
            LOCAL => streams::document_iterator(Arc::clone(&self.index_cache), message.clone()).await,
            REMOTE => documents,
            STREAM => Self::DocumentsStream
        }
    }
}

impl SearchServer {
    /// Perform a distributed operation across multiple nodes for the requested shards and return an
    /// aggregated response
    async fn shards_request<Op>(&self, request: tonic::Request<Op::Request>) -> Result<Response<Op::Response>>
    where
        Op: SearcherOp,
    {
        let coordinator = !request.metadata().contains_key(HEADER_LOCAL_ONLY);
        let request = request.into_inner();

        let shards = request.shards()?;

        let response = if coordinator {
            // We are the requested searcher to perform a distributed query
            self.distributed_query::<Op>(request, shards).await?
        } else {
            // This is a hopped node, i.e., another searcher has delegated this part of the query to
            // us. We must query our shards and return either a full or partial response or an error.
            // We won't hop to any other node
            Self::local_query::<Op>(Arc::clone(&self.index_cache), request, shards).await?
        };
        Ok(Response::new(response))
    }

    /// Perform a distributed query over a partitioned dataset across a cluster of nodes.
    ///
    /// Partitions (shards) are distributed and replicated across the cluster. This function uses a
    /// scatter-gather pattern to query all partitions and return an aggregated response. It handles
    /// partial failure and retries failed partitions until success or exhaustion.
    async fn distributed_query<Op>(&self, request: Op::Request, shards: Vec<Uuid>) -> NidxResult<Op::Response>
    where
        Op: SearcherOp,
    {
        let mut partitioner = QueryPartitioner::new(&self.shard_selector, &shards)?;

        let mut responses = vec![];
        let mut pending: HashSet<Uuid> = HashSet::from_iter(shards.clone());
        while !pending.is_empty() {
            for response in self
                .scatter_gather::<Op>(&mut partitioner, request.clone(), &pending)
                .await?
            {
                // The response includes a list of successful shards, that may be a subset of the
                // requested ones. This is the way we communicate partial failures.
                let shards = response
                    .shards()
                    .expect("This is an internal response, we always send valid UUIDs");
                for shard_id in shards {
                    pending.remove(&shard_id);
                }
                responses.push(response);
            }
        }

        let merged = if responses.len() == 1 {
            responses.pop().unwrap()
        } else {
            Op::merge(&request, responses)
        };
        Ok(merged)
    }

    /// Perform a scatter-gather cycle using the preferred node for each shard. This operation will
    /// group shards by node and scatter the requests across nodes. Then, we'll wait for all of them
    /// and gather the results
    ///
    /// NOTE that cycles are less time-efficient than immediately requesting failed nodes, as tail
    /// latency can increase due to slow/faulty nodes
    #[instrument(skip_all, fields(partitions = shards.len(), nodes = Empty))]
    async fn scatter_gather<Op>(
        &self,
        partitioner: &mut QueryPartitioner,
        request: Op::Request,
        shards: &HashSet<Uuid>,
    ) -> NidxResult<Vec<Op::Response>>
    where
        Op: SearcherOp,
    {
        let mut groups = HashMap::new();
        for shard_id in shards.iter() {
            let Some(node) = partitioner.next_node_for_shard(shard_id) else {
                // A shard doesn't have more nodes to query but we haven't finished yet. We
                // won't be able to complete the request in all partitions, so we abort
                error!(?shard_id, "Error in search, exhausted all available nodes for shard");
                // Propagate a NotFound error. Note that we can only arrive here due to NotFound
                // errors as they are the only ones we retry. If at some point we handle more,
                // this will be an incorrect assumption
                return Err(NidxError::NotFound);
            };
            groups
                .entry(node)
                .and_modify(|shards: &mut Vec<Uuid>| shards.push(*shard_id))
                .or_insert(vec![*shard_id]);
        }
        Span::current().record("nodes", groups.len());

        // Distribute requests across nodes
        let mut tasks = JoinSet::new();
        for (node, shard_ids) in groups {
            tasks.spawn(
                self.node_query::<Op>(node, shard_ids, request.clone())
                    .await?
                    .instrument(Span::current()),
            );
        }

        // Aggregate results
        let mut responses = vec![];
        while let Some(join) = tasks.join_next().await {
            match join {
                Ok(Ok(response)) => {
                    responses.push(response);
                }
                Ok(Err(NidxError::NotFound)) => {
                    // shard not found in searcher, probably due to a
                    // topology change the shard is not yet where it should
                }
                Ok(Err(NidxError::GrpcError(status))) if status.code() == Code::NotFound => {
                    // same as above
                }
                Ok(Err(NidxError::GrpcError(status))) if status.code() == Code::Unavailable => {
                    // searcher peer temporarily unavailable, will retry with another node
                }
                Ok(Err(search_error)) => {
                    return Err(search_error);
                }
                Err(join_error) => {
                    // Either a panic or a cancellation happened while searching
                    return Err(NidxError::from(join_error));
                }
            }
        }

        Ok(responses)
    }

    async fn node_query<Op>(
        &self,
        node: SearcherNode,
        shards: Vec<Uuid>,
        request: Op::Request,
    ) -> NidxResult<Pin<Box<dyn Future<Output = NidxResult<Op::Response>> + Send + 'static>>>
    where
        Op: SearcherOp,
    {
        match node {
            SearcherNode::This => {
                let index_cache = Arc::clone(&self.index_cache);
                Ok(Box::pin(async move {
                    Self::local_query::<Op>(index_cache, request, shards).await
                }))
            }
            SearcherNode::Remote(ref hostname) => {
                match self.get_client(hostname).await {
                    Ok(client) => Ok(Box::pin(async move {
                        Self::remote_query::<Op>(client, request, shards).await
                    })),
                    Err(e) => {
                        // A client for this node is not available, although we've seen it
                        // in the k8s cluster. We skip it and will retry those shards on
                        // another node to complete the request
                        warn!(
                            ?node,
                            ?shards,
                            "{}",
                            format!("Error getting a client for node '{hostname}': {e}")
                        );
                        Err(e)
                    }
                }
            }
        }
    }

    async fn local_query<Op>(
        index_cache: Arc<IndexCache>,
        request: Op::Request,
        shards: Vec<Uuid>,
    ) -> NidxResult<Op::Response>
    where
        Op: SearcherOp,
    {
        let parts = Op::local(index_cache, request.clone(), shards).await?;
        let merged = Op::merge(&request, parts);
        Ok(merged)
    }

    async fn remote_query<Op>(
        client: SearcherClient,
        mut request: Op::Request,
        shards: Vec<Uuid>,
    ) -> NidxResult<Op::Response>
    where
        Op: SearcherOp,
    {
        // Send the query to a different node specifying only a subset of shards
        request.set_shards(&shards);

        // We do include a marker header to indicate we already hopped in
        // the cluster. This avoids an infinite loop across nodes
        let mut request = Request::new(request);
        request.metadata_mut().insert(HEADER_LOCAL_ONLY, "1".parse().unwrap());

        let response = Op::remote(client, request)
            .await
            .map_err(NidxError::GrpcError)?
            .into_inner();
        Ok(response)
    }
}

/// `SearcherOp` is a trait to abstract gRPC operations over multiple shards in
/// order to compose generic distributed query algorithms on top.
///
/// Each operator can be executed locally or remotely and exposes how to merge
/// multiple responses into a single aggregated one.
trait SearcherOp: Clone + Send {
    type Request: Clone + Sharded + Send + 'static;
    type Response: Send + Sharded + 'static;

    fn local(
        index_cache: Arc<IndexCache>,
        request: Self::Request,
        shards: Vec<Uuid>,
    ) -> impl std::future::Future<Output = NidxResult<Vec<Self::Response>>> + Send;

    /// Specific gRPC call for this operation
    fn remote(
        client: SearcherClient,
        request: tonic::Request<Self::Request>,
    ) -> impl std::future::Future<Output = tonic::Result<Response<Self::Response>>> + Send;

    fn merge(request: &Self::Request, partitions: Vec<Self::Response>) -> Self::Response;
}

#[derive(Clone)]
struct SearchOp;

impl SearcherOp for SearchOp {
    type Request = SearchRequest;
    type Response = SearchResponse;

    async fn local(
        index_cache: Arc<IndexCache>,
        request: Self::Request,
        shards: Vec<Uuid>,
    ) -> NidxResult<Vec<Self::Response>> {
        shard_search::search(index_cache, request, shards).await
    }

    async fn remote(
        mut client: SearcherClient,
        request: tonic::Request<Self::Request>,
    ) -> tonic::Result<Response<Self::Response>> {
        client.search(request).await
    }

    fn merge(request: &Self::Request, mut partitions: Vec<Self::Response>) -> Self::Response {
        if partitions.len() == 1 {
            partitions.pop().unwrap()
        } else {
            let order_by = OrderBy::from(request);
            let limit = Limit(request.result_per_page as usize);
            shard_merge::merge_search(partitions, order_by, limit)
        }
    }
}

#[derive(Clone)]
struct SuggestOp;

impl SearcherOp for SuggestOp {
    type Request = SuggestRequest;
    type Response = SuggestResponse;

    async fn local(
        index_cache: Arc<IndexCache>,
        request: Self::Request,
        shards: Vec<Uuid>,
    ) -> NidxResult<Vec<Self::Response>> {
        shard_suggest::suggest(index_cache, request, shards).await
    }

    async fn remote(
        mut client: SearcherClient,
        request: tonic::Request<Self::Request>,
    ) -> tonic::Result<Response<Self::Response>> {
        client.suggest(request).await
    }

    fn merge(request: &Self::Request, mut partitions: Vec<Self::Response>) -> Self::Response {
        if partitions.len() == 1 {
            partitions.pop().unwrap()
        } else {
            let limit = Limit(request.top_k as usize);
            shard_merge::merge_suggest(partitions, limit)
        }
    }
}

#[derive(Clone)]
struct GraphSearchOp;

impl SearcherOp for GraphSearchOp {
    type Request = GraphSearchRequest;
    type Response = GraphSearchResponse;

    async fn local(
        index_cache: Arc<IndexCache>,
        request: Self::Request,
        shards: Vec<Uuid>,
    ) -> NidxResult<Vec<Self::Response>> {
        shard_search::graph_search(index_cache, request, shards).await
    }

    async fn remote(
        mut client: SearcherClient,
        request: tonic::Request<Self::Request>,
    ) -> tonic::Result<Response<Self::Response>> {
        client.graph_search(request).await
    }

    fn merge(_: &Self::Request, mut partitions: Vec<Self::Response>) -> Self::Response {
        if partitions.len() == 1 {
            partitions.pop().unwrap()
        } else {
            shard_merge::merge_graph(partitions)
        }
    }
}

/// Helper struct for a scatter-gather pattern.
///
/// For any given set of shards, it decides which are the best nodes to query
/// each shard. The struct consumes itself while answering.
struct QueryPartitioner {
    shard_nodes: HashMap<Uuid, Vec<SearcherNode>>,
}

impl QueryPartitioner {
    fn new(shard_selector: &ShardSelector, shards: &[Uuid]) -> NidxResult<Self> {
        let mut shard_nodes = HashMap::new();
        for shard_id in shards {
            let nodes = shard_selector.nodes_for_shard(shard_id);
            if nodes.is_empty() {
                // We haven't found any node with this shard. As we'll never be able to return a
                // full result, we fail fast
                return Err(NidxError::NotFound);
            }
            shard_nodes.insert(*shard_id, nodes);
        }
        Ok(Self { shard_nodes })
    }

    /// Return the next preferred node to query for a shard.
    ///
    /// *Panics* if a called with a shard that wasn't in the original set
    fn next_node_for_shard(&mut self, shard: &Uuid) -> Option<SearcherNode> {
        let nodes = self.shard_nodes.get_mut(shard).unwrap();
        if !nodes.is_empty() { Some(nodes.remove(0)) } else { None }
    }
}

/// Simple trait to abstract over request/response protobuffers that operate on
/// a set of shards
pub trait Sharded: Debug {
    fn shards(&self) -> NidxResult<Vec<Uuid>>;
    fn set_shards(&mut self, shards: &[Uuid]);
}

macro_rules! impl_sharded_trait {
    ($message:ty, shards_field=$shards_field:ident) => {
        impl Sharded for $message {
            fn shards(&self) -> NidxResult<Vec<Uuid>> {
                validate_shards(&self.$shards_field)
            }

            fn set_shards(&mut self, shards: &[Uuid]) {
                self.$shards_field = shards.iter().map(|x| x.to_string()).collect();
            }
        }
    };
}

impl_sharded_trait!(SearchRequest, shards_field = shard_ids);
impl_sharded_trait!(SearchResponse, shards_field = shard_ids);
impl_sharded_trait!(SuggestRequest, shards_field = shard_ids);
impl_sharded_trait!(SuggestResponse, shards_field = shard_ids);
impl_sharded_trait!(GraphSearchRequest, shards_field = shard_ids);
impl_sharded_trait!(GraphSearchResponse, shards_field = shard_ids);

fn validate_shards(shards: &[String]) -> NidxResult<Vec<Uuid>> {
    let mut valid = Vec::with_capacity(shards.len());
    for shard_id in shards {
        let shard_id = Uuid::parse_str(shard_id).map_err(NidxError::from)?;
        valid.push(shard_id);
    }
    Ok(valid)
}
