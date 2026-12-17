// Copyright 2026 Bosutech XXI S.L.
// Licensed under the Apache License, Version 2.0.

use nidx_protos::{
    lpg::{lpg_writer_server::LpgWriter, *},
    nidx_api_client::NidxApiClient,
    noderesources::ShardId,
    nodewriter::{NewShardRequest, VectorIndexConfig, VectorType},
    utils::VectorSimilarity,
};
use serde_json::Value;
use sqlx::{PgPool, Postgres, Transaction};
use tonic::transport::Channel;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::lpg_writer::Mutation;

type Reply<T> = Result<Response<T>, Status>;

// Leave space in the indexer's 4 MiB gRPC limit for the delivery envelope.
const MAX_SNAPSHOT_BYTES: usize = 3 * 1024 * 1024;

// nidx shards require a vectorset. Graph records are not embedded yet, so this
// placeholder stays empty.
const DEFAULT_VECTORSET: &str = "lpg-default";
const DEFAULT_VECTOR_DIMENSION: u32 = 768;

#[derive(Clone)]
pub struct LpgWriterService {
    pool: PgPool,
    api: NidxApiClient<Channel>,
}

impl LpgWriterService {
    pub fn new(pool: PgPool, api: NidxApiClient<Channel>) -> Self {
        Self { pool, api }
    }

    async fn lock_graph(&self, tenant_id: Uuid) -> Result<GraphWrite, Status> {
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        sqlx::query("SELECT tenant_id FROM lpg_graphs WHERE tenant_id = $1 AND state = 'ready' FOR UPDATE")
            .bind(tenant_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_error)?;
        Ok(GraphWrite { tx, tenant_id })
    }
}

struct GraphWrite {
    tx: Transaction<'static, Postgres>,
    tenant_id: Uuid,
}

impl GraphWrite {
    async fn shard_for_insert(&mut self) -> Result<Uuid, Status> {
        let shards: Vec<Uuid> = sqlx::query_scalar("SELECT shard_id FROM lpg_shards WHERE tenant_id = $1 LIMIT 2")
            .bind(self.tenant_id)
            .fetch_all(&mut *self.tx)
            .await
            .map_err(db_error)?;
        let [shard_id] = shards.as_slice() else {
            tracing::error!(tenant_id = %self.tenant_id, "LPG writes require exactly one shard for new records");
            return Err(Status::failed_precondition(
                "LPG writes require exactly one shard for new records",
            ));
        };
        Ok(*shard_id)
    }

    async fn enqueue(&mut self, shard_id: Uuid, event: Mutation) -> Result<(), Status> {
        let payload = serde_json::to_string(&event).map_err(|_| Status::internal("cannot serialize LPG mutation"))?;
        if payload.len() > MAX_SNAPSHOT_BYTES {
            return Err(Status::resource_exhausted("serialized LPG mutation exceeds 3 MiB"));
        }
        sqlx::query("INSERT INTO lpg_outbox (shard_id, tenant_id, payload) VALUES ($1, $2, $3::text::jsonb)")
            .bind(shard_id)
            .bind(self.tenant_id)
            .bind(payload)
            .execute(&mut *self.tx)
            .await
            .map_err(db_error)?;
        Ok(())
    }

    async fn commit(mut self, shard_id: Uuid, event: Mutation) -> Result<(), Status> {
        self.enqueue(shard_id, event).await?;
        self.tx.commit().await.map_err(db_error)
    }
}

fn tenant(id: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(id).map_err(|_| Status::invalid_argument("tenant_id must be a UUID"))
}

fn properties(raw: Option<&str>) -> Result<Value, Status> {
    serde_json::from_str::<Value>(raw.unwrap_or("{}"))
        .ok()
        .filter(Value::is_object)
        .ok_or_else(|| Status::invalid_argument("properties must be a JSON object"))
}

fn validate_labels(labels: &[String]) -> Result<(), Status> {
    if labels.is_empty() || labels.iter().any(|label| label.trim().is_empty()) {
        return Err(Status::invalid_argument("at least one nonempty label is required"));
    }
    Ok(())
}

fn validate_taxonomies(paths: &[String]) -> Result<(), Status> {
    if paths.iter().any(|path| !path.starts_with('/') || path.contains('\0')) {
        return Err(Status::invalid_argument(
            "taxonomy paths must start with '/' and cannot contain NUL",
        ));
    }
    Ok(())
}

fn db_error(err: sqlx::Error) -> Status {
    match &err {
        sqlx::Error::RowNotFound => Status::not_found("graph or entity not found"),
        sqlx::Error::Database(e) if e.is_foreign_key_violation() => {
            Status::failed_precondition("edge endpoints must exist and incident edges must be deleted first")
        }
        sqlx::Error::Database(e) if e.is_unique_violation() => Status::already_exists("graph already exists"),
        sqlx::Error::Database(e) if e.code().is_some_and(|code| code.starts_with("22")) => {
            Status::invalid_argument("value cannot be stored in PostgreSQL")
        }
        _ => {
            tracing::error!(error = %err, "LPG database operation failed");
            Status::internal("LPG database operation failed")
        }
    }
}

#[derive(sqlx::FromRow)]
struct NodeRow {
    #[sqlx(rename = "node_id")]
    id: i64,
    labels: Vec<String>,
    properties: Value,
    taxonomies: Vec<String>,
    shard_id: Uuid,
}

impl NodeRow {
    fn response(&self) -> Response<Node> {
        Response::new(Node {
            id: self.id,
            labels: self.labels.clone(),
            properties: self.properties.to_string(),
            taxonomies: self.taxonomies.clone(),
        })
    }

    async fn commit(self, write: GraphWrite) -> Reply<Node> {
        let response = self.response();
        write
            .commit(
                self.shard_id,
                Mutation::UpsertNode {
                    id: self.id,
                    labels: self.labels,
                    properties: self.properties,
                    taxonomies: self.taxonomies,
                },
            )
            .await?;
        Ok(response)
    }
}

#[derive(sqlx::FromRow)]
struct EdgeRow {
    #[sqlx(rename = "edge_id")]
    id: i64,
    labels: Vec<String>,
    properties: Value,
    #[sqlx(rename = "source_node")]
    source: i64,
    #[sqlx(rename = "destination_node")]
    destination: i64,
    shard_id: Uuid,
}

impl EdgeRow {
    fn response(&self) -> Response<Edge> {
        Response::new(Edge {
            id: self.id,
            labels: self.labels.clone(),
            properties: self.properties.to_string(),
            source: self.source,
            destination: self.destination,
        })
    }

    async fn commit(self, write: GraphWrite) -> Reply<Edge> {
        let response = self.response();
        write
            .commit(
                self.shard_id,
                Mutation::UpsertEdge {
                    id: self.id,
                    labels: self.labels,
                    properties: self.properties,
                    source: self.source,
                    destination: self.destination,
                },
            )
            .await?;
        Ok(response)
    }
}

fn graph(tenant_id: Uuid, properties: Value) -> Response<Graph> {
    Response::new(Graph {
        tenant_id: tenant_id.to_string(),
        properties: properties.to_string(),
    })
}

fn new_shard_request(tenant_id: Uuid) -> NewShardRequest {
    NewShardRequest {
        kbid: tenant_id.to_string(),
        vectorsets_configs: [(
            DEFAULT_VECTORSET.to_string(),
            VectorIndexConfig {
                similarity: VectorSimilarity::Dot.into(),
                normalize_vectors: false,
                vector_type: VectorType::DenseF32.into(),
                vector_dimension: Some(DEFAULT_VECTOR_DIMENSION),
            },
        )]
        .into(),
        features: vec![crate::api::shards::LPG_FEATURE.to_string()],
        ..Default::default()
    }
}

fn shard_key(shard_id: Uuid) -> ShardId {
    ShardId {
        id: shard_id.to_string(),
    }
}

#[tonic::async_trait]
impl LpgWriter for LpgWriterService {
    async fn create_graph(&self, request: Request<CreateGraphRequest>) -> Reply<Graph> {
        let req = request.into_inner();
        let tenant_id = tenant(&req.tenant_id)?;
        let properties = properties(req.properties.as_deref())?;
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        // The uncommitted row blocks concurrent creations for this tenant until
        // the shard is stored or the transaction rolls back.
        let inserted = sqlx::query(
            "INSERT INTO lpg_graphs (tenant_id, properties, state) VALUES ($1, $2, 'ready') ON CONFLICT DO NOTHING",
        )
        .bind(tenant_id)
        .bind(&properties)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        if inserted.rows_affected() == 0 {
            return Err(Status::already_exists("graph already exists"));
        }
        let shard = self.api.clone().new_shard(new_shard_request(tenant_id)).await?;
        let shard_id = Uuid::parse_str(&shard.into_inner().id).map_err(|e| Status::internal(e.to_string()))?;
        let stored = async {
            sqlx::query("INSERT INTO lpg_shards (tenant_id, shard_id) VALUES ($1, $2)")
                .bind(tenant_id)
                .bind(shard_id)
                .execute(&mut *tx)
                .await?;
            tx.commit().await
        }
        .await;
        if let Err(error) = stored {
            // Best effort: an unrecorded shard is never written to.
            if let Err(cleanup) = self.api.clone().delete_shard(shard_key(shard_id)).await {
                tracing::warn!(%shard_id, ?cleanup, "Failed to delete unrecorded LPG shard");
            }
            return Err(db_error(error));
        }
        Ok(graph(tenant_id, properties))
    }

    async fn get_graph(&self, request: Request<GraphKey>) -> Reply<Graph> {
        let tenant_id = tenant(&request.into_inner().tenant_id)?;
        let properties =
            sqlx::query_scalar("SELECT properties FROM lpg_graphs WHERE tenant_id = $1 AND state = 'ready'")
                .bind(tenant_id)
                .fetch_one(&self.pool)
                .await
                .map_err(db_error)?;
        Ok(graph(tenant_id, properties))
    }

    async fn update_graph(&self, request: Request<UpdateGraphRequest>) -> Reply<Graph> {
        let req = request.into_inner();
        let tenant_id = tenant(&req.tenant_id)?;
        let properties = properties(Some(&req.properties))?;
        // UPDATE itself takes the row lock; there is no graph-properties event.
        sqlx::query(
            "UPDATE lpg_graphs SET properties = $2 WHERE tenant_id = $1 AND state = 'ready' RETURNING tenant_id",
        )
        .bind(tenant_id)
        .bind(&properties)
        .fetch_one(&self.pool)
        .await
        .map_err(db_error)?;
        Ok(graph(tenant_id, properties))
    }

    async fn delete_graph(&self, request: Request<GraphKey>) -> Reply<()> {
        let tenant_id = tenant(&request.into_inner().tenant_id)?;
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        // Fence new writes before deleting any remote shard; a failed RPC must
        // leave those writes fenced until a retry finishes the deletion.
        sqlx::query(
            "UPDATE lpg_graphs SET state = 'deleting'
             WHERE tenant_id = $1 AND state IN ('ready', 'deleting') RETURNING tenant_id",
        )
        .bind(tenant_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        let locked =
            sqlx::query("SELECT tenant_id FROM lpg_graphs WHERE tenant_id = $1 AND state = 'deleting' FOR UPDATE")
                .bind(tenant_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_error)?;
        if locked.is_none() {
            return Ok(Response::new(()));
        }
        let shards: Vec<Uuid> =
            sqlx::query_scalar("SELECT shard_id FROM lpg_shards WHERE tenant_id = $1 ORDER BY shard_id")
                .bind(tenant_id)
                .fetch_all(&mut *tx)
                .await
                .map_err(db_error)?;
        for shard_id in shards {
            self.api.clone().delete_shard(shard_key(shard_id)).await?;
        }
        // Remove incident edges before cascading the node deletion (FK RESTRICT).
        sqlx::query("DELETE FROM lpg_edges WHERE tenant_id = $1")
            .bind(tenant_id)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        sqlx::query("DELETE FROM lpg_graphs WHERE tenant_id = $1")
            .bind(tenant_id)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(Response::new(()))
    }

    async fn create_node(&self, request: Request<CreateNodeRequest>) -> Reply<Node> {
        let req = request.into_inner();
        let tenant_id = tenant(&req.tenant_id)?;
        validate_labels(&req.labels)?;
        validate_taxonomies(&req.taxonomies)?;
        let properties = properties(req.properties.as_deref())?;
        let mut write = self.lock_graph(tenant_id).await?;
        let shard_id = write.shard_for_insert().await?;
        let row: NodeRow = sqlx::query_as(
            "INSERT INTO lpg_nodes (tenant_id, labels, properties, taxonomies, shard_id) VALUES ($1,$2,$3,$4,$5)
             RETURNING node_id, labels, properties, taxonomies, shard_id",
        )
        .bind(tenant_id)
        .bind(req.labels)
        .bind(properties)
        .bind(req.taxonomies)
        .bind(shard_id)
        .fetch_one(&mut *write.tx)
        .await
        .map_err(db_error)?;
        row.commit(write).await
    }

    async fn get_node(&self, request: Request<EntityKey>) -> Reply<Node> {
        let req = request.into_inner();
        let row: NodeRow = sqlx::query_as(
            "SELECT node_id, labels, properties, taxonomies, shard_id FROM lpg_nodes WHERE tenant_id = $1 AND node_id = $2",
        )
        .bind(tenant(&req.tenant_id)?)
        .bind(req.id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_error)?;
        Ok(row.response())
    }

    async fn update_node(&self, request: Request<UpdateNodeRequest>) -> Reply<Node> {
        let req = request.into_inner();
        let tenant_id = tenant(&req.tenant_id)?;
        validate_taxonomies(&req.taxonomies)?;
        let properties = properties(Some(&req.properties))?;
        let mut write = self.lock_graph(tenant_id).await?;
        let row: NodeRow = sqlx::query_as(
            "UPDATE lpg_nodes SET properties = $3, taxonomies = $4 WHERE tenant_id = $1 AND node_id = $2
             RETURNING node_id, labels, properties, taxonomies, shard_id",
        )
        .bind(tenant_id)
        .bind(req.id)
        .bind(properties)
        .bind(req.taxonomies)
        .fetch_one(&mut *write.tx)
        .await
        .map_err(db_error)?;
        row.commit(write).await
    }

    async fn delete_node(&self, request: Request<EntityKey>) -> Reply<()> {
        let req = request.into_inner();
        let tenant_id = tenant(&req.tenant_id)?;
        let mut write = self.lock_graph(tenant_id).await?;
        let shard_id =
            sqlx::query_scalar("DELETE FROM lpg_nodes WHERE tenant_id = $1 AND node_id = $2 RETURNING shard_id")
                .bind(tenant_id)
                .bind(req.id)
                .fetch_one(&mut *write.tx)
                .await
                .map_err(db_error)?;
        write.commit(shard_id, Mutation::DeleteNode { id: req.id }).await?;
        Ok(Response::new(()))
    }

    async fn create_edge(&self, request: Request<CreateEdgeRequest>) -> Reply<Edge> {
        let req = request.into_inner();
        let tenant_id = tenant(&req.tenant_id)?;
        validate_labels(&req.labels)?;
        let properties = properties(req.properties.as_deref())?;
        let mut write = self.lock_graph(tenant_id).await?;
        let shard_id = write.shard_for_insert().await?;
        let row: EdgeRow = sqlx::query_as(
            "INSERT INTO lpg_edges (tenant_id, labels, properties, source_node, destination_node, shard_id)
             VALUES ($1,$2,$3,$4,$5,$6)
             RETURNING edge_id, labels, properties, source_node, destination_node, shard_id",
        )
        .bind(tenant_id)
        .bind(req.labels)
        .bind(properties)
        .bind(req.source)
        .bind(req.destination)
        .bind(shard_id)
        .fetch_one(&mut *write.tx)
        .await
        .map_err(db_error)?;
        row.commit(write).await
    }

    async fn get_edge(&self, request: Request<EntityKey>) -> Reply<Edge> {
        let req = request.into_inner();
        let row: EdgeRow = sqlx::query_as(
            "SELECT edge_id, labels, properties, source_node, destination_node, shard_id
             FROM lpg_edges WHERE tenant_id = $1 AND edge_id = $2",
        )
        .bind(tenant(&req.tenant_id)?)
        .bind(req.id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_error)?;
        Ok(row.response())
    }

    async fn update_edge(&self, request: Request<UpdateEdgeRequest>) -> Reply<Edge> {
        let req = request.into_inner();
        let tenant_id = tenant(&req.tenant_id)?;
        let properties = properties(Some(&req.properties))?;
        let mut write = self.lock_graph(tenant_id).await?;
        let row: EdgeRow = sqlx::query_as(
            "UPDATE lpg_edges SET properties = $3 WHERE tenant_id = $1 AND edge_id = $2
             RETURNING edge_id, labels, properties, source_node, destination_node, shard_id",
        )
        .bind(tenant_id)
        .bind(req.id)
        .bind(properties)
        .fetch_one(&mut *write.tx)
        .await
        .map_err(db_error)?;
        row.commit(write).await
    }

    async fn delete_edge(&self, request: Request<EntityKey>) -> Reply<()> {
        let req = request.into_inner();
        let tenant_id = tenant(&req.tenant_id)?;
        let mut write = self.lock_graph(tenant_id).await?;
        let shard_id =
            sqlx::query_scalar("DELETE FROM lpg_edges WHERE tenant_id = $1 AND edge_id = $2 RETURNING shard_id")
                .bind(tenant_id)
                .bind(req.id)
                .fetch_one(&mut *write.tx)
                .await
                .map_err(db_error)?;
        write.commit(shard_id, Mutation::DeleteEdge { id: req.id }).await?;
        Ok(Response::new(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tonic::Code;

    async fn service(pool: &PgPool) -> LpgWriterService {
        use crate::{NidxMetadata, Settings, api::grpc::ApiServer, grpc_server::GrpcServer, settings::EnvSettings};

        sqlx::query("CREATE SCHEMA metadata").execute(pool).await.unwrap();
        let metadata_pool = PgPool::connect_with(
            pool.connect_options()
                .as_ref()
                .clone()
                .options([("search_path", "metadata")]),
        )
        .await
        .unwrap();
        let metadata = NidxMetadata::new_with_pool(metadata_pool).await.unwrap();
        let settings = EnvSettings::from_map([("STORAGE__OBJECT_STORE".to_owned(), "memory".to_owned())].into());
        let server = GrpcServer::new("127.0.0.1:0").await.unwrap();
        let url = format!("http://127.0.0.1:{}", server.port().unwrap());
        tokio::spawn(server.serve(
            ApiServer::new(&Settings { metadata, settings }).into_router(),
            Default::default(),
        ));
        LpgWriterService::new(pool.clone(), NidxApiClient::connect(url).await.unwrap())
    }

    fn create(tenant_id: &str) -> Request<CreateGraphRequest> {
        Request::new(CreateGraphRequest {
            tenant_id: tenant_id.into(),
            properties: None,
        })
    }

    fn key(tenant_id: &str, id: i64) -> Request<EntityKey> {
        Request::new(EntityKey {
            tenant_id: tenant_id.into(),
            id,
        })
    }

    fn node(tenant_id: &str) -> Request<CreateNodeRequest> {
        Request::new(CreateNodeRequest {
            tenant_id: tenant_id.into(),
            labels: vec!["Person".into(), "Employee".into()],
            ..Default::default()
        })
    }

    #[sqlx::test(migrations = "./lpg_migrations")]
    async fn graph_lifecycle(pool: PgPool) {
        let service = service(&pool).await;
        let tenant_id = Uuid::new_v4().to_string();
        let graph_key = || {
            Request::new(GraphKey {
                tenant_id: tenant_id.clone(),
            })
        };
        let (a, b) = tokio::join!(
            service.create_graph(create(&tenant_id)),
            service.create_graph(create(&tenant_id))
        );
        assert!(a.is_ok() ^ b.is_ok());
        assert_eq!(a.err().or(b.err()).unwrap().code(), Code::AlreadyExists);
        let shards: Vec<Uuid> = sqlx::query_scalar("SELECT shard_id FROM lpg_shards WHERE tenant_id = $1")
            .bind(tenant(&tenant_id).unwrap())
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(shards.len(), 1);
        service
            .update_graph(Request::new(UpdateGraphRequest {
                tenant_id: tenant_id.clone(),
                properties: r#"{"updated":true}"#.into(),
            }))
            .await
            .unwrap();
        assert_eq!(
            service.get_graph(graph_key()).await.unwrap().into_inner().properties,
            r#"{"updated":true}"#
        );

        let id = service.create_node(node(&tenant_id)).await.unwrap().into_inner().id;
        service
            .create_edge(Request::new(CreateEdgeRequest {
                tenant_id: tenant_id.clone(),
                source: id,
                destination: id,
                labels: vec!["Knows".into()],
                properties: None,
            }))
            .await
            .unwrap();
        service.delete_graph(graph_key()).await.unwrap();
        service.create_graph(create(&tenant_id)).await.unwrap();
        assert_eq!(
            service.get_node(key(&tenant_id, id)).await.unwrap_err().code(),
            Code::NotFound
        );
        let events: Vec<(Uuid, Value)> = sqlx::query_as("SELECT shard_id, payload FROM lpg_outbox ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(events.len(), 2);
        assert!(events.iter().all(|(shard, _)| *shard == shards[0]));
        let recreated: Uuid = sqlx::query_scalar("SELECT shard_id FROM lpg_shards")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_ne!(shards[0], recreated);
    }

    #[sqlx::test(migrations = "./lpg_migrations")]
    async fn graph_deletion_retries_after_remote_commit(pool: PgPool) -> anyhow::Result<()> {
        let service = service(&pool).await;
        let tenant_id = Uuid::new_v4();
        let tenant = tenant_id.to_string();
        let key = || {
            Request::new(GraphKey {
                tenant_id: tenant.clone(),
            })
        };
        service.create_graph(create(&tenant)).await?;
        let shard: Uuid = sqlx::query_scalar("SELECT shard_id FROM lpg_shards")
            .fetch_one(&pool)
            .await?;
        let indexes = service
            .api
            .clone()
            .list_vector_sets(shard_key(shard))
            .await?
            .into_inner()
            .vectorsets;
        assert_eq!(indexes.len(), 1);

        // Interrupted deletion: fenced in PostgreSQL and already deleted in nidx.
        sqlx::query("UPDATE lpg_graphs SET state = 'deleting' WHERE tenant_id = $1")
            .bind(tenant_id)
            .execute(&pool)
            .await?;
        service.api.clone().delete_shard(shard_key(shard)).await?;
        assert_eq!(
            service.create_node(node(&tenant)).await.unwrap_err().code(),
            Code::NotFound
        );
        assert_eq!(
            service.create_graph(create(&tenant)).await.unwrap_err().code(),
            Code::AlreadyExists
        );
        service.delete_graph(key()).await?;
        let counts: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM lpg_graphs), (SELECT count(*) FROM lpg_shards), (SELECT count(*) FROM lpg_outbox)",
        ).fetch_one(&pool).await?;
        assert_eq!(counts, (0, 0, 0));
        Ok(())
    }

    #[sqlx::test(migrations = "./lpg_migrations")]
    async fn routes_mutations_to_stored_shards(pool: PgPool) -> anyhow::Result<()> {
        let service = service(&pool).await;
        let tenant_id = Uuid::new_v4();
        let tenant = tenant_id.to_string();
        service.create_graph(create(&tenant)).await?;
        let old_node = service.create_node(node(&tenant)).await?.into_inner().id;
        let create_edge = |destination| {
            Request::new(CreateEdgeRequest {
                tenant_id: tenant.clone(),
                source: old_node,
                destination,
                labels: vec!["Knows".into()],
                properties: None,
            })
        };
        let old_edge = service.create_edge(create_edge(old_node)).await?.into_inner().id;
        let new_node = service.create_node(node(&tenant)).await?.into_inner().id;
        let cross_shard_edge = service.create_edge(create_edge(new_node)).await?.into_inner().id;

        // Simulate records already assigned across two shards, without a V0 allocator.
        let mut write = service.lock_graph(tenant_id).await?;
        let original = write.shard_for_insert().await?;
        let second = service.api.clone().new_shard(new_shard_request(tenant_id)).await?;
        let second = Uuid::parse_str(&second.into_inner().id)?;
        sqlx::query("INSERT INTO lpg_shards (tenant_id, shard_id) VALUES ($1, $2)")
            .bind(tenant_id)
            .bind(second)
            .execute(&mut *write.tx)
            .await?;
        sqlx::query("UPDATE lpg_nodes SET shard_id = $3 WHERE tenant_id = $1 AND node_id = $2")
            .bind(tenant_id)
            .bind(new_node)
            .bind(second)
            .execute(&mut *write.tx)
            .await?;
        sqlx::query("UPDATE lpg_edges SET shard_id = $3 WHERE tenant_id = $1 AND edge_id = $2")
            .bind(tenant_id)
            .bind(cross_shard_edge)
            .bind(second)
            .execute(&mut *write.tx)
            .await?;
        write.tx.commit().await?;

        assert_eq!(
            service.create_node(node(&tenant)).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        assert_eq!(
            service.create_edge(create_edge(new_node)).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        service
            .update_node(Request::new(UpdateNodeRequest {
                tenant_id: tenant.clone(),
                id: new_node,
                properties: r#"{"updated":true}"#.into(),
                taxonomies: vec![],
            }))
            .await?;
        service
            .update_edge(Request::new(UpdateEdgeRequest {
                tenant_id: tenant.clone(),
                id: cross_shard_edge,
                properties: r#"{"updated":true}"#.into(),
            }))
            .await?;
        service.delete_edge(key(&tenant, old_edge)).await?;
        assert_eq!(
            service.delete_node(key(&tenant, old_node)).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        service.delete_edge(key(&tenant, cross_shard_edge)).await?;
        service.delete_node(key(&tenant, old_node)).await?;
        service
            .delete_graph(Request::new(GraphKey { tenant_id: tenant }))
            .await?;

        let events: Vec<(Uuid, Value)> = sqlx::query_as("SELECT shard_id, payload FROM lpg_outbox ORDER BY id")
            .fetch_all(&pool)
            .await?;
        let shards: Vec<_> = events.iter().map(|(shard, _)| *shard).collect();
        assert_eq!(
            shards,
            [
                original, original, original, original, second, second, original, second, original,
            ]
        );
        assert_eq!(events[8].1, json!({"DeleteNode": {"id": old_node}}));
        for shard in [original, second] {
            assert!(
                service
                    .api
                    .clone()
                    .get_shard(nidx_protos::nodereader::GetShardRequest {
                        shard_id: Some(shard_key(shard)),
                        ..Default::default()
                    })
                    .await
                    .is_err()
            );
        }
        Ok(())
    }

    #[sqlx::test(migrations = "./lpg_migrations")]
    async fn tenant_scoped_mutations_and_restrict(pool: PgPool) {
        let service = service(&pool).await;
        let tenant_id = Uuid::new_v4().to_string();
        let other = Uuid::new_v4().to_string();
        for id in [&tenant_id, &other] {
            service.create_graph(create(id)).await.unwrap();
        }
        let id = service.create_node(node(&tenant_id)).await.unwrap().into_inner().id;
        let another = service.create_node(node(&other)).await.unwrap().into_inner().id;
        assert_eq!(
            service.get_node(key(&other, id)).await.unwrap_err().code(),
            Code::NotFound
        );
        let make_edge = |destination| {
            Request::new(CreateEdgeRequest {
                tenant_id: tenant_id.clone(),
                source: id,
                destination,
                labels: vec!["Knows".into()],
                properties: None,
            })
        };
        assert_eq!(
            service.create_edge(make_edge(another)).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        let edge = service.create_edge(make_edge(id)).await.unwrap().into_inner();
        assert_eq!(
            service.delete_node(key(&tenant_id, id)).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        let update = service
            .update_edge(Request::new(UpdateEdgeRequest {
                tenant_id: tenant_id.clone(),
                id: edge.id,
                properties: r#"{"weight":3}"#.into(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            service.get_edge(key(&tenant_id, edge.id)).await.unwrap().into_inner(),
            update
        );
        service.delete_edge(key(&tenant_id, edge.id)).await.unwrap();
        service.delete_node(key(&tenant_id, id)).await.unwrap();

        let events: Vec<Value> = sqlx::query_scalar("SELECT payload FROM lpg_outbox WHERE tenant_id = $1 ORDER BY id")
            .bind(tenant(&tenant_id).unwrap())
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(events.len(), 5);
        assert_eq!(
            events[2],
            json!({"UpsertEdge":{"id":edge.id,"source":id,"destination":id,"labels":["Knows"],"properties":{"weight":3}}})
        );
        assert_eq!(events[3], json!({"DeleteEdge":{"id":edge.id}}));
        assert_eq!(events[4], json!({"DeleteNode":{"id":id}}));
    }

    #[sqlx::test(migrations = "./lpg_migrations")]
    async fn updates_publish_in_order_and_roll_back_on_outbox_failure(pool: PgPool) {
        let service = service(&pool).await;
        let tenant_id = Uuid::new_v4().to_string();
        service.create_graph(create(&tenant_id)).await.unwrap();
        let id = service.create_node(node(&tenant_id)).await.unwrap().into_inner().id;
        let update = |n| {
            Request::new(UpdateNodeRequest {
                tenant_id: tenant_id.clone(),
                id,
                properties: json!({"n": n}).to_string(),
                taxonomies: vec![format!("/people/{n}")],
            })
        };
        let (a, b) = tokio::join!(service.update_node(update(1)), service.update_node(update(2)));
        a.unwrap();
        b.unwrap();
        let last = service.get_node(key(&tenant_id, id)).await.unwrap().into_inner();
        let event: Value = sqlx::query_scalar("SELECT payload FROM lpg_outbox ORDER BY id DESC LIMIT 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            event,
            json!({"UpsertNode":{"id":id,"labels":["Person","Employee"],"properties":properties(Some(&last.properties)).unwrap(),"taxonomies":last.taxonomies}})
        );
        sqlx::query("ALTER TABLE lpg_outbox ADD CHECK (false) NOT VALID")
            .execute(&pool)
            .await
            .unwrap();
        assert!(service.update_node(update(3)).await.is_err());
        assert_eq!(service.get_node(key(&tenant_id, id)).await.unwrap().into_inner(), last);
    }

    #[sqlx::test(migrations = "./lpg_migrations")]
    async fn snapshot_limit_is_atomic_and_includes_unchanged_fields(pool: PgPool) {
        let service = service(&pool).await;
        let tenant_id = Uuid::new_v4().to_string();
        service.create_graph(create(&tenant_id)).await.unwrap();
        let mut req = node(&tenant_id).into_inner();
        req.properties = Some(r#"{"text":""}"#.into());
        let id = service.create_node(Request::new(req)).await.unwrap().into_inner().id;
        let base: Value = sqlx::query_scalar("SELECT payload FROM lpg_outbox ORDER BY id DESC LIMIT 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let text_len = MAX_SNAPSHOT_BYTES - serde_json::to_vec(&base).unwrap().len();
        let update = |len| {
            Request::new(UpdateNodeRequest {
                tenant_id: tenant_id.clone(),
                id,
                properties: json!({"text": "x".repeat(len)}).to_string(),
                taxonomies: vec![],
            })
        };
        service.update_node(update(text_len)).await.unwrap();
        assert_eq!(
            service.update_node(update(text_len + 1)).await.unwrap_err().code(),
            Code::ResourceExhausted
        );
        let stored = service.get_node(key(&tenant_id, id)).await.unwrap().into_inner();
        assert_eq!(
            properties(Some(&stored.properties)).unwrap()["text"]
                .as_str()
                .unwrap()
                .len(),
            text_len
        );
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM lpg_outbox")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 2);
    }

    #[test]
    fn rejects_invalid_inputs() {
        for raw in ["null", "[]", "true", r#""text""#, ""] {
            assert_eq!(properties(Some(raw)).unwrap_err().code(), Code::InvalidArgument);
        }
        assert!(validate_labels(&[]).is_err());
        assert!(validate_labels(&["ok".into(), " ".into()]).is_err());
        assert!(validate_taxonomies(&["/".into(), "/people/employee".into()]).is_ok());
        assert!(validate_taxonomies(&["people".into()]).is_err());
        assert!(validate_taxonomies(&["/people\0employee".into()]).is_err());
        assert!(tenant("not-a-uuid").is_err());
    }
}
