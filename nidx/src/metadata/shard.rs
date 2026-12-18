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

use sqlx::types::time::PrimitiveDateTime;
use uuid::Uuid;

use super::db::{Exec, IntoExec, json_uuids, now};
use super::index::*;

#[derive(sqlx::FromRow)]
pub struct Shard {
    pub id: Uuid,
    pub kbid: Uuid,
    pub deleted_at: Option<PrimitiveDateTime>,
}

pub struct IndexStats {
    pub records: i64,
    pub size_bytes: i64,
}

impl Shard {
    pub async fn create(meta: impl IntoExec<'_>, kbid: Uuid) -> sqlx::Result<Shard> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_as!(Shard, "INSERT INTO shards (kbid) VALUES ($1) RETURNING *", kbid)
                    .fetch_one(e)
                    .await
            }
            Exec::Sqlite(e) => {
                sqlx::query_as("INSERT INTO shards (id, kbid) VALUES (?, ?) RETURNING *")
                    .bind(Uuid::new_v4())
                    .bind(kbid)
                    .fetch_one(e)
                    .await
            }
        }
    }

    pub async fn get(meta: impl IntoExec<'_>, id: Uuid) -> sqlx::Result<Shard> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_as!(Shard, "SELECT * FROM shards WHERE id = $1 AND deleted_at IS NULL", id)
                    .fetch_one(e)
                    .await
            }
            Exec::Sqlite(e) => {
                sqlx::query_as("SELECT * FROM shards WHERE id = ? AND deleted_at IS NULL")
                    .bind(id)
                    .fetch_one(e)
                    .await
            }
        }
    }

    pub async fn exist_many(meta: impl IntoExec<'_>, ids: &[Uuid]) -> sqlx::Result<Vec<Uuid>> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_scalar!("SELECT id FROM shards WHERE id = ANY($1) AND deleted_at IS NULL", ids)
                    .fetch_all(e)
                    .await
            }
            Exec::Sqlite(e) => {
                sqlx::query_scalar(
                    "SELECT id FROM shards WHERE id IN (SELECT unhex(value) FROM json_each(?)) AND deleted_at IS NULL",
                )
                .bind(json_uuids(ids))
                .fetch_all(e)
                .await
            }
        }
    }

    pub async fn mark_delete(&self, meta: impl IntoExec<'_>) -> sqlx::Result<()> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query!("UPDATE shards SET deleted_at = NOW() WHERE id = $1", self.id)
                    .execute(e)
                    .await?;
            }
            Exec::Sqlite(e) => {
                sqlx::query("UPDATE shards SET deleted_at = ? WHERE id = ?")
                    .bind(now())
                    .bind(self.id)
                    .execute(e)
                    .await?;
            }
        };
        Ok(())
    }

    pub async fn indexes(&self, meta: impl IntoExec<'_>) -> sqlx::Result<Vec<Index>> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_as!(
                    Index,
                    r#"SELECT id, shard_id, kind as "kind: IndexKind", name, configuration, updated_at, deleted_at
               FROM indexes where shard_id = $1"#,
                    self.id
                )
                .fetch_all(e)
                .await
            }
            Exec::Sqlite(e) => {
                sqlx::query_as(&format!(
                    "SELECT {SQLITE_INDEX_COLUMNS} FROM indexes WHERE shard_id = ?"
                ))
                .bind(self.id)
                .fetch_all(e)
                .await
            }
        }
    }

    pub async fn stats(&self, meta: impl IntoExec<'_>) -> sqlx::Result<HashMap<IndexKind, IndexStats>> {
        let results: Vec<(IndexKind, i64, i64)> = match meta.into_exec() {
            Exec::Pg(e) => sqlx::query!(
                r#"SELECT
                   kind as "kind: IndexKind",
                   SUM(records)::bigint as "records!",
                   SUM(size_bytes)::bigint as "size_bytes!"
               FROM indexes
               JOIN segments ON index_id = indexes.id
               WHERE shard_id = $1
               AND indexes.deleted_at IS NULL
               AND segments.delete_at IS NULL
               GROUP BY kind"#,
                self.id
            )
            .fetch_all(e)
            .await?
            .into_iter()
            .map(|r| (r.kind, r.records, r.size_bytes))
            .collect(),
            Exec::Sqlite(e) => sqlx::query_as(
                "SELECT kind, CAST(COALESCE(SUM(records), 0) AS INTEGER), CAST(COALESCE(SUM(size_bytes), 0) AS INTEGER)
                     FROM indexes
                     JOIN segments ON index_id = indexes.id
                     WHERE shard_id = ?
                     AND indexes.deleted_at IS NULL
                     AND segments.delete_at IS NULL
                     GROUP BY kind",
            )
            .bind(self.id)
            .fetch_all(e)
            .await?,
        };

        Ok(results
            .into_iter()
            .map(|(kind, records, size_bytes)| (kind, IndexStats { records, size_bytes }))
            .collect())
    }

    pub async fn list_ids(meta: impl IntoExec<'_>) -> sqlx::Result<Vec<Uuid>> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_scalar("SELECT id FROM shards WHERE deleted_at IS NULL")
                    .fetch_all(e)
                    .await
            }
            Exec::Sqlite(e) => {
                sqlx::query_scalar("SELECT id FROM shards WHERE deleted_at IS NULL")
                    .fetch_all(e)
                    .await
            }
        }
    }
}
