// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use nidx_protos::lpg::lpg_writer_server::LpgWriterServer;
use nidx_protos::{LpgIndexMessage, nidx_api_client::NidxApiClient, nidx_indexer_client::NidxIndexerClient};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;
use tonic::transport::{Channel, Endpoint};
use uuid::Uuid;

use crate::{grpc_server::GrpcServer, lpg_jetstream::LpgPublisher, settings::LpgWriterSettings};

mod service;
pub use service::LpgWriterService;

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Mutation {
    UpsertNode {
        id: i64,
        labels: Vec<String>,
        properties: Value,
        taxonomies: Vec<String>,
    },
    DeleteNode {
        id: i64,
    },
    UpsertEdge {
        id: i64,
        labels: Vec<String>,
        properties: Value,
        source: i64,
        destination: i64,
    },
    DeleteEdge {
        id: i64,
    },
}

pub async fn run(settings: LpgWriterSettings, shutdown: CancellationToken) -> anyhow::Result<()> {
    let delivery = match (settings.indexer_url, settings.nats_server) {
        (Some(url), None) => Delivery::Grpc(NidxIndexerClient::new(endpoint(url)?.connect_lazy())),
        (None, Some(server)) => Delivery::JetStream(LpgPublisher::new(async_nats::connect(server).await?)),
        _ => anyhow::bail!("Configure exactly one of LPG_WRITER__INDEXER_URL or LPG_WRITER__NATS_SERVER"),
    };
    let pool = PgPool::connect(&settings.database_url).await?;
    sqlx::migrate!("./lpg_migrations").run(&pool).await?;
    let router = tonic::service::Routes::new(LpgWriterServer::new(LpgWriterService::new(
        pool.clone(),
        NidxApiClient::new(endpoint(settings.api_url)?.connect_lazy()),
    )))
    .into_axum_router();
    let server = GrpcServer::new("0.0.0.0:10004").await?;
    tokio::try_join!(
        server.serve(router, shutdown.clone()),
        dispatch(pool, delivery, shutdown)
    )?;
    Ok(())
}

fn endpoint(url: String) -> anyhow::Result<Endpoint> {
    Ok(Endpoint::from_shared(url)?
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(30)))
}

enum Delivery {
    Grpc(NidxIndexerClient<Channel>),
    JetStream(LpgPublisher),
}

impl Delivery {
    async fn send(&mut self, message: LpgIndexMessage) -> anyhow::Result<()> {
        match self {
            Self::Grpc(client) => {
                let response = client.index_lpg(message).await?.into_inner();
                anyhow::ensure!(
                    response.status == nidx_protos::op_status::Status::Ok as i32,
                    "Indexer did not acknowledge the event"
                );
                Ok(())
            }
            Self::JetStream(publisher) => publisher.publish(message).await,
        }
    }
}

async fn dispatch(pool: PgPool, mut delivery: Delivery, shutdown: CancellationToken) -> anyhow::Result<()> {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            result = deliver_one(&pool, &mut delivery) => match result {
                Ok(true) => continue,
                Ok(false) => (),
                Err(error) => tracing::error!(%error, "Cannot drain LPG outbox"),
            }
        }
        tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            _ = tokio::time::sleep(Duration::from_millis(250)) => (),
        }
    }
}

async fn deliver_one(pool: &PgPool, delivery: &mut Delivery) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;
    // SKIP LOCKED alone could deliver event N+1 while another writer is sending N.
    // Only the oldest unacknowledged event for each tenant is eligible.
    let row: Option<(i64, Uuid, Uuid, Value)> = sqlx::query_as(
        "SELECT id, tenant_id, shard_id, payload FROM lpg_outbox q
         WHERE next_attempt_at <= now() AND NOT EXISTS (
             SELECT 1 FROM lpg_outbox prev WHERE prev.tenant_id = q.tenant_id AND prev.id < q.id
         ) ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED",
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some((id, tenant, shard, payload)) = row else {
        return Ok(false);
    };
    let message = LpgIndexMessage {
        tenant_id: tenant.to_string(),
        shard_id: shard.to_string(),
        event_id: id,
        mutation_json: serde_json::to_vec(&payload)?,
    };
    match delivery.send(message).await {
        Ok(_) => {
            sqlx::query("DELETE FROM lpg_outbox WHERE id = $1")
                .bind(id)
                .execute(&mut *tx)
                .await?;
        }
        Err(status) => {
            tracing::warn!(id, %tenant, %shard, %status, "LPG index delivery failed; will retry");
            sqlx::query("UPDATE lpg_outbox SET attempts = least(attempts + 1, 16), next_attempt_at = now() + make_interval(secs => least(60, 1 << least(attempts, 6))) WHERE id = $1")
                .bind(id).execute(&mut *tx).await?;
        }
    }
    tx.commit().await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nidx_protos::{
        IndexMessage, OpStatus,
        nidx_indexer_server::{NidxIndexer, NidxIndexerServer},
    };
    use tonic::{Request, Response, Status};

    struct RejectFirst;

    #[tonic::async_trait]
    impl NidxIndexer for RejectFirst {
        async fn index(&self, _: Request<IndexMessage>) -> Result<Response<OpStatus>, Status> {
            Err(Status::unimplemented("resource indexing"))
        }

        async fn index_lpg(&self, request: Request<LpgIndexMessage>) -> Result<Response<OpStatus>, Status> {
            if request.into_inner().event_id == 1 {
                Err(Status::unavailable("try later"))
            } else {
                Ok(Response::new(OpStatus::default()))
            }
        }
    }

    #[sqlx::test(migrations = "./lpg_migrations")]
    async fn failed_delivery_blocks_only_its_tenant(pool: PgPool) -> anyhow::Result<()> {
        let a = Uuid::new_v4();
        for tenant in [a, a, Uuid::new_v4()] {
            sqlx::query("INSERT INTO lpg_outbox (tenant_id, shard_id, payload) VALUES ($1, $2, $3)")
                .bind(tenant)
                .bind(Uuid::new_v4())
                .bind(serde_json::to_value(Mutation::DeleteNode { id: 1 })?)
                .execute(&pool)
                .await?;
        }
        let server = GrpcServer::new("127.0.0.1:0").await?;
        let url = format!("http://127.0.0.1:{}", server.port()?);
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(server.serve(
            tonic::service::Routes::new(NidxIndexerServer::new(RejectFirst)).into_axum_router(),
            shutdown.clone(),
        ));
        let mut client = Delivery::Grpc(NidxIndexerClient::connect(url).await?);
        assert!(deliver_one(&pool, &mut client).await?);
        assert!(deliver_one(&pool, &mut client).await?);
        let pending: Vec<(i64, i32)> = sqlx::query_as("SELECT id, attempts FROM lpg_outbox ORDER BY id")
            .fetch_all(&pool)
            .await?;
        assert_eq!(pending, [(1, 1), (2, 0)]);
        shutdown.cancel();
        task.await??;
        Ok(())
    }

    #[sqlx::test(migrations = false)]
    async fn committed_graph_reaches_both_indexes(meta_pool: PgPool) -> anyhow::Result<()> {
        use crate::{NidxMetadata, Settings, indexer::IndexerServer, settings::EnvSettings};
        use nidx_protos::lpg::{
            CreateEdgeRequest, CreateGraphRequest, CreateNodeRequest, lpg_writer_client::LpgWriterClient,
        };

        // Isolate both migration histories in the temporary test database.
        sqlx::query("CREATE SCHEMA writer").execute(&meta_pool).await?;
        let writer_pool = PgPool::connect_with(
            meta_pool
                .connect_options()
                .as_ref()
                .clone()
                .options([("search_path", "writer")]),
        )
        .await?;
        sqlx::migrate!("./lpg_migrations").run(&writer_pool).await?;
        let metadata = NidxMetadata::new_with_pool(meta_pool.clone()).await?;
        let settings = EnvSettings::from_map(
            [
                ("INDEXER__OBJECT_STORE".to_owned(), "memory".to_owned()),
                ("STORAGE__OBJECT_STORE".to_owned(), "memory".to_owned()),
            ]
            .into(),
        );
        let server = GrpcServer::new("127.0.0.1:0").await?;
        let url = format!("http://127.0.0.1:{}", server.port()?);
        let settings = Settings {
            metadata: metadata.clone(),
            settings,
        };
        let api = NidxApiClient::new(endpoint(url.clone())?.connect_lazy());
        let router = tonic::service::Routes::new(NidxIndexerServer::new(IndexerServer::new(settings.clone())?))
            .add_service(nidx_protos::nidx_api_server::NidxApiServer::new(
                crate::api::grpc::ApiServer::new(&settings),
            ))
            .add_service(LpgWriterServer::new(LpgWriterService::new(writer_pool.clone(), api)))
            .into_axum_router();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(server.serve(router, shutdown.clone()));
        let mut writer = LpgWriterClient::connect(url.clone()).await?;
        let mut indexer = Delivery::Grpc(NidxIndexerClient::connect(url).await?);
        let tenant_id = Uuid::new_v4().to_string();
        writer
            .create_graph(CreateGraphRequest {
                tenant_id: tenant_id.clone(),
                ..Default::default()
            })
            .await?;
        let node = writer
            .create_node(CreateNodeRequest {
                tenant_id: tenant_id.clone(),
                labels: vec!["Person".into()],
                properties: Some(r#"{"age":37}"#.into()),
                taxonomies: vec!["/region/europe".into()],
            })
            .await?
            .into_inner();
        writer
            .create_edge(CreateEdgeRequest {
                tenant_id: tenant_id.clone(),
                source: node.id,
                destination: node.id,
                labels: vec!["KNOWS".into()],
                properties: None,
            })
            .await?;
        for _ in 0..2 {
            assert!(deliver_one(&writer_pool, &mut indexer).await?);
        }
        assert!(!deliver_one(&writer_pool, &mut indexer).await?);
        let segments: Vec<(String, i64)> = sqlx::query_as(
            "SELECT i.name, s.records FROM indexes i JOIN segments s ON s.index_id = i.id
             WHERE i.kind = 'lpg' AND s.delete_at IS NULL ORDER BY i.name",
        )
        .fetch_all(&meta_pool)
        .await?;
        assert_eq!(segments, [("edges".to_owned(), 1), ("nodes".to_owned(), 1)]);
        shutdown.cancel();
        task.await??;
        Ok(())
    }
}
