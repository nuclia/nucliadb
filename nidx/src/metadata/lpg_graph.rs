// Copyright 2021 Bosutech XXI S.L.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

use sqlx::{Executor, Postgres};
use uuid::Uuid;

#[derive(sqlx::FromRow)]
pub struct LpgGraph {
    pub tenant_id: Uuid,
    pub shard_id: Uuid,
    pub configuration: Vec<u8>,
}

impl LpgGraph {
    pub async fn list(
        meta: impl Executor<'_, Database = Postgres>,
        after: Option<Uuid>,
        limit: i64,
    ) -> sqlx::Result<Vec<Self>> {
        sqlx::query_as(
            "SELECT g.tenant_id, g.shard_id, g.configuration FROM lpg_graphs g
             JOIN shards s ON s.id = g.shard_id
             WHERE s.deleted_at IS NULL AND ($1::uuid IS NULL OR g.tenant_id > $1)
             ORDER BY g.tenant_id LIMIT $2",
        )
        .bind(after)
        .bind(limit)
        .fetch_all(meta)
        .await
    }

    pub async fn get(meta: impl Executor<'_, Database = Postgres>, tenant_id: Uuid) -> sqlx::Result<Self> {
        sqlx::query_as("SELECT tenant_id, shard_id, configuration FROM lpg_graphs WHERE tenant_id = $1")
            .bind(tenant_id)
            .fetch_one(meta)
            .await
    }

    pub async fn create(&self, meta: impl Executor<'_, Database = Postgres>) -> sqlx::Result<()> {
        sqlx::query("INSERT INTO lpg_graphs (tenant_id, shard_id, configuration) VALUES ($1, $2, $3)")
            .bind(self.tenant_id)
            .bind(self.shard_id)
            .bind(&self.configuration)
            .execute(meta)
            .await?;
        Ok(())
    }

    pub async fn delete(meta: impl Executor<'_, Database = Postgres>, tenant_id: Uuid) -> sqlx::Result<()> {
        sqlx::query("DELETE FROM lpg_graphs WHERE tenant_id = $1")
            .bind(tenant_id)
            .execute(meta)
            .await?;
        Ok(())
    }

    pub async fn lock(meta: impl Executor<'_, Database = Postgres>, tenant_id: Uuid) -> sqlx::Result<()> {
        // Serialize graph lifecycle changes across API instances, including first creation.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(format!("lpg:{tenant_id}"))
            .execute(meta)
            .await?;
        Ok(())
    }
}
