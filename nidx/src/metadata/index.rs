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

use std::{any::TypeId, path::PathBuf};

use anyhow::anyhow;
use nidx_relation::RelationConfig;
use nidx_text::TextConfig;
use nidx_vector::config::VectorConfig;
use serde::{Deserialize, Serialize};
use serde_json::Map;
use sqlx::{
    self,
    types::{JsonValue, time::PrimitiveDateTime},
};
use uuid::Uuid;

use super::db::{Exec, IntoExec, json_ids, json_uuids, now};
use super::segment::Segment;

/// Columns to select an [`Index`] in SQLite. `configuration` may be NULL, which is decoded as JSON null
pub(crate) const SQLITE_INDEX_COLUMNS: &str =
    "id, shard_id, kind, name, COALESCE(configuration, 'null') AS configuration, updated_at, deleted_at";

#[derive(sqlx::Type, Copy, Clone, PartialEq, Eq, Hash, Debug)]
#[sqlx(type_name = "index_kind", rename_all = "snake_case")]
pub enum IndexKind {
    Text,
    Paragraph,
    Vector,
    Relation,
    VectorRelationNode,
    VectorRelationEdge,
    Json,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, sqlx::Type, Serialize, Deserialize)]
#[sqlx(transparent)]
pub struct IndexId(pub(super) i64);
impl From<i64> for IndexId {
    fn from(value: i64) -> Self {
        Self(value)
    }
}
impl IndexId {
    pub fn local_path(&self) -> PathBuf {
        PathBuf::from(format!("{}", self.0))
    }

    pub(crate) fn sql(&self) -> i64 {
        self.0
    }
}

#[derive(Clone, sqlx::FromRow)]
pub struct Index {
    pub id: IndexId,
    pub shard_id: Uuid,
    pub kind: IndexKind,
    pub name: String,
    pub configuration: JsonValue,
    pub updated_at: PrimitiveDateTime,
    pub deleted_at: Option<PrimitiveDateTime>,
}

pub enum IndexConfig {
    Text(TextConfig),
    Paragraph(()),
    Vector(VectorConfig),
    Relation(RelationConfig),
    VectorRelationNode(VectorConfig),
    VectorRelationEdge(VectorConfig),
    Json(()),
}

impl Index {
    pub async fn create(
        meta: impl IntoExec<'_>,
        shard_id: Uuid,
        name: &str,
        config: IndexConfig,
    ) -> Result<Index, anyhow::Error> {
        let kind = config.kind();
        let json_config = serde_json::to_value(&config)?;
        let (id, updated_at) = match meta.into_exec() {
            Exec::Pg(e) => {
                let inserted = sqlx::query!(
                    r#"INSERT INTO indexes (shard_id, kind, name, configuration)
               VALUES ($1, $2, $3, $4)
               RETURNING id AS "id: IndexId", updated_at"#,
                    shard_id,
                    kind as IndexKind,
                    name,
                    json_config,
                )
                .fetch_one(e)
                .await?;
                (inserted.id, inserted.updated_at)
            }
            Exec::Sqlite(e) => {
                let mut locked = e.lock().await?;
                let updated_at = now();
                let id = sqlx::query_scalar(
                    "INSERT INTO indexes (shard_id, kind, name, configuration, updated_at)
                     VALUES (?, ?, ?, ?, ?) RETURNING id",
                )
                .bind(shard_id)
                .bind(kind)
                .bind(name)
                .bind(&json_config)
                .bind(updated_at)
                .fetch_one(locked.conn())
                .await?;
                locked.commit().await?;
                (id, updated_at)
            }
        };
        Ok(Index {
            id,
            shard_id,
            kind,
            name: name.to_owned(),
            configuration: json_config,
            updated_at,
            deleted_at: None,
        })
    }

    pub async fn get(meta: impl IntoExec<'_>, id: IndexId) -> sqlx::Result<Index> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_as!(
                    Index,
                    r#"SELECT id, shard_id, kind as "kind: IndexKind", name, configuration, updated_at, deleted_at
               FROM indexes
               WHERE id = $1 AND deleted_at IS NULL"#,
                    id as IndexId
                )
                .fetch_one(e)
                .await
            }
            Exec::Sqlite(e) => {
                sqlx::query_as(&format!(
                    "SELECT {SQLITE_INDEX_COLUMNS} FROM indexes WHERE id = ? AND deleted_at IS NULL"
                ))
                .bind(id)
                .fetch_one(e)
                .await
            }
        }
    }

    pub async fn get_many(meta: impl IntoExec<'_>, ids: &[&IndexId]) -> sqlx::Result<Vec<Index>> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_as!(
                    Index,
                    r#"SELECT id, shard_id, kind as "kind: IndexKind", name, configuration, updated_at, deleted_at
               FROM indexes
               WHERE id = ANY($1) AND deleted_at IS NULL"#,
                    ids as &[&IndexId]
                )
                .fetch_all(e)
                .await
            }
            Exec::Sqlite(e) => {
                sqlx::query_as(&format!(
                    "SELECT {SQLITE_INDEX_COLUMNS} FROM indexes
                     WHERE id IN (SELECT value FROM json_each(?)) AND deleted_at IS NULL"
                ))
                .bind(json_ids(ids.iter().map(|id| id.0)))
                .fetch_all(e)
                .await
            }
        }
    }

    pub async fn find(meta: impl IntoExec<'_>, shard_id: Uuid, kind: IndexKind, name: &str) -> sqlx::Result<Index> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_as!(
                    Index,
                    r#"SELECT id, shard_id, kind as "kind: IndexKind", name, configuration, updated_at, deleted_at
               FROM indexes
               WHERE shard_id = $1 AND kind = $2 AND name = $3 AND deleted_at IS NULL"#,
                    shard_id,
                    kind as IndexKind,
                    name
                )
                .fetch_one(e)
                .await
            }
            Exec::Sqlite(e) => {
                sqlx::query_as(&format!(
                    "SELECT {SQLITE_INDEX_COLUMNS} FROM indexes
                     WHERE shard_id = ? AND kind = ? AND name = ? AND deleted_at IS NULL"
                ))
                .bind(shard_id)
                .bind(kind)
                .bind(name)
                .fetch_one(e)
                .await
            }
        }
    }

    pub async fn for_shard(meta: impl IntoExec<'_>, shard_id: Uuid) -> sqlx::Result<Vec<Index>> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_as!(
                    Index,
                    r#"SELECT id, shard_id, kind as "kind: IndexKind", name, configuration, updated_at, deleted_at
               FROM indexes
               WHERE shard_id = $1 AND deleted_at IS NULL"#,
                    shard_id
                )
                .fetch_all(e)
                .await
            }
            Exec::Sqlite(e) => {
                sqlx::query_as(&format!(
                    "SELECT {SQLITE_INDEX_COLUMNS} FROM indexes WHERE shard_id = ? AND deleted_at IS NULL"
                ))
                .bind(shard_id)
                .fetch_all(e)
                .await
            }
        }
    }

    pub async fn for_shards(meta: impl IntoExec<'_>, shard_ids: &[Uuid]) -> sqlx::Result<Vec<Index>> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_as!(
                    Index,
                    r#"SELECT id, shard_id, kind as "kind: IndexKind", name, configuration, updated_at, deleted_at
               FROM indexes
               WHERE shard_id = ANY($1) AND deleted_at IS NULL"#,
                    shard_ids
                )
                .fetch_all(e)
                .await
            }
            Exec::Sqlite(e) => {
                sqlx::query_as(&format!(
                    "SELECT {SQLITE_INDEX_COLUMNS} FROM indexes
                     WHERE shard_id IN (SELECT unhex(value) FROM json_each(?)) AND deleted_at IS NULL"
                ))
                .bind(json_uuids(shard_ids))
                .fetch_all(e)
                .await
            }
        }
    }

    /// Mark indexes as updated. If there is a transaction already updating the index (holding a lock), it will skip
    /// the update since it's already being updated by another transaction. This means this function should be called
    /// after the changes it made are committed, in another transaction.
    pub async fn updated_many(meta: impl IntoExec<'_>, index_id: &[IndexId]) -> sqlx::Result<()> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query!(
                    "UPDATE indexes SET updated_at = NOW() WHERE id IN (
                SELECT id FROM indexes WHERE id = ANY ($1) FOR NO KEY UPDATE SKIP LOCKED
            )",
                    index_id as &[IndexId]
                )
                .execute(e)
                .await?;
            }
            Exec::Sqlite(e) => {
                // SQLite serializes writes, so there are no concurrent updates to skip. The timestamp is
                // generated while holding the write lock so it follows commit order.
                let mut locked = e.lock().await?;
                sqlx::query("UPDATE indexes SET updated_at = ? WHERE id IN (SELECT value FROM json_each(?))")
                    .bind(now())
                    .bind(json_ids(index_id.iter().map(|id| id.0)))
                    .execute(locked.conn())
                    .await?;
                locked.commit().await?;
            }
        }
        Ok(())
    }

    pub async fn update_config(
        meta: impl IntoExec<'_>,
        index_id: &IndexId,
        config: IndexConfig,
    ) -> Result<(), anyhow::Error> {
        let json_config = serde_json::to_value(&config)?;
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query!(
                    "UPDATE indexes SET configuration = $1, updated_at = NOW() WHERE id = $2",
                    json_config,
                    index_id as &IndexId,
                )
                .execute(e)
                .await?;
            }
            Exec::Sqlite(e) => {
                let mut locked = e.lock().await?;
                sqlx::query("UPDATE indexes SET configuration = ?, updated_at = ? WHERE id = ?")
                    .bind(&json_config)
                    .bind(now())
                    .bind(index_id)
                    .execute(locked.conn())
                    .await?;
                locked.commit().await?;
            }
        }
        Ok(())
    }

    pub async fn recently_updated(
        meta: impl IntoExec<'_>,
        shards: &Vec<Uuid>,
        newer_than: PrimitiveDateTime,
    ) -> sqlx::Result<Vec<Index>> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_as!(
                    Index,
                    r#"SELECT id, shard_id, kind as "kind: IndexKind", name, configuration, updated_at, deleted_at
               FROM indexes
               WHERE shard_id = ANY($1)
               AND updated_at > $2
               AND deleted_at IS NULL
               ORDER BY updated_at"#,
                    shards,
                    newer_than
                )
                .fetch_all(e)
                .await
            }
            Exec::Sqlite(e) => {
                sqlx::query_as(&format!(
                    "SELECT {SQLITE_INDEX_COLUMNS} FROM indexes
                     WHERE shard_id IN (SELECT unhex(value) FROM json_each(?))
                     AND updated_at > ?
                     AND deleted_at IS NULL
                     ORDER BY updated_at"
                ))
                .bind(json_uuids(shards))
                .bind(newer_than)
                .fetch_all(e)
                .await
            }
        }
    }

    pub async fn mark_delete(&self, meta: impl IntoExec<'_>) -> sqlx::Result<()> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query!(
                    "UPDATE indexes SET deleted_at = NOW(), name = name || '-deleted-' || gen_random_uuid() WHERE id = $1",
                    self.id as IndexId
                )
                .execute(e)
                .await?;
            }
            Exec::Sqlite(e) => {
                sqlx::query("UPDATE indexes SET deleted_at = ?, name = name || '-deleted-' || ? WHERE id = ?")
                    .bind(now())
                    .bind(Uuid::new_v4().to_string())
                    .bind(self.id)
                    .execute(e)
                    .await?;
            }
        };
        Ok(())
    }

    pub async fn delete(&self, meta: impl IntoExec<'_>) -> sqlx::Result<()> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query!("DELETE FROM indexes WHERE id = $1", self.id as IndexId)
                    .execute(e)
                    .await?;
            }
            Exec::Sqlite(e) => {
                sqlx::query("DELETE FROM indexes WHERE id = ?")
                    .bind(self.id)
                    .execute(e)
                    .await?;
            }
        };
        Ok(())
    }

    pub async fn marked_to_delete(meta: impl IntoExec<'_>) -> sqlx::Result<Vec<Index>> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_as!(
                    Index,
                    r#"SELECT id, shard_id, kind as "kind: IndexKind", name, configuration, updated_at, deleted_at
               FROM indexes
               WHERE deleted_at IS NOT NULL"#,
                )
                .fetch_all(e)
                .await
            }
            Exec::Sqlite(e) => {
                sqlx::query_as(&format!(
                    "SELECT {SQLITE_INDEX_COLUMNS} FROM indexes WHERE deleted_at IS NOT NULL"
                ))
                .fetch_all(e)
                .await
            }
        }
    }

    pub async fn segments(&self, meta: impl IntoExec<'_>) -> sqlx::Result<Vec<Segment>> {
        Segment::in_index(meta, self.id).await
    }

    pub fn config<T: for<'de> Deserialize<'de> + 'static>(&self) -> anyhow::Result<T> {
        let config_type = match self.kind {
            IndexKind::Vector | IndexKind::VectorRelationNode | IndexKind::VectorRelationEdge => {
                TypeId::of::<VectorConfig>()
            }
            IndexKind::Text => TypeId::of::<TextConfig>(),
            IndexKind::Relation => TypeId::of::<RelationConfig>(),
            _ => TypeId::of::<()>(),
        };

        if TypeId::of::<T>() != config_type {
            return Err(anyhow!("Invalid index type while getting configuration"));
        }
        if self.configuration.is_null() {
            // Deserialize null as if it was an empty dictionary for better backwards compatibility
            // when adding configuration to an index for the first time
            Ok(serde_json::from_value::<T>(JsonValue::Object(Map::new()))?)
        } else {
            Ok(serde_json::from_value::<T>(self.configuration.clone())?)
        }
    }
}

impl IndexConfig {
    pub fn kind(&self) -> IndexKind {
        match self {
            Self::Text(_) => IndexKind::Text,
            Self::Paragraph(_) => IndexKind::Paragraph,
            Self::Vector(_) => IndexKind::Vector,
            Self::Relation(_) => IndexKind::Relation,
            Self::VectorRelationNode(_) => IndexKind::VectorRelationNode,
            Self::VectorRelationEdge(_) => IndexKind::VectorRelationEdge,
            Self::Json(_) => IndexKind::Json,
        }
    }
}

impl Serialize for IndexConfig {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::Text(config) => config.serialize(serializer),
            Self::Paragraph(config) => config.serialize(serializer),
            Self::Vector(config) => config.serialize(serializer),
            Self::Relation(config) => config.serialize(serializer),
            Self::VectorRelationNode(config) => config.serialize(serializer),
            Self::VectorRelationEdge(config) => config.serialize(serializer),
            Self::Json(config) => config.serialize(serializer),
        }
    }
}

impl From<VectorConfig> for IndexConfig {
    fn from(value: VectorConfig) -> Self {
        match value.entity {
            nidx_vector::config::IndexEntity::Paragraph => Self::Vector(value),
            nidx_vector::config::IndexEntity::RelationNode => Self::VectorRelationNode(value),
            nidx_vector::config::IndexEntity::RelationEdge => Self::VectorRelationEdge(value),
        }
    }
}

impl TryInto<VectorConfig> for IndexConfig {
    type Error = anyhow::Error;

    fn try_into(self) -> Result<VectorConfig, Self::Error> {
        if let Self::Vector(config) = self {
            Ok(config)
        } else {
            let kind = self.kind();
            Err(anyhow!("Can't convert to vector config from {kind:?}"))
        }
    }
}

impl IndexConfig {
    pub fn new_text() -> Self {
        Self::Text(TextConfig::default())
    }

    pub fn new_paragraph() -> Self {
        Self::Paragraph(())
    }

    pub fn new_relation() -> Self {
        Self::Relation(RelationConfig::default())
    }

    pub fn new_json() -> Self {
        Self::Json(())
    }
}

#[cfg(test)]
mod tests {
    use nidx_text::TextConfig;
    use uuid::Uuid;

    use macro_rules_attribute::apply;

    use crate::{
        NidxMetadata, db_test,
        metadata::{Exec, Index, IndexConfig, IntoExec, Pool, Shard},
    };

    #[apply(db_test!)]
    async fn test_text_config(pool: Pool) -> anyhow::Result<()> {
        let meta = NidxMetadata::new_with_pool(pool).await.unwrap();

        // Default version for new indexes is 4
        let shard = Shard::create(&meta.pool, Uuid::new_v4()).await.unwrap();
        let index = Index::create(&meta.pool, shard.id, "multilingual", IndexConfig::new_text())
            .await
            .unwrap();
        assert_eq!(index.config::<TextConfig>()?.version, 5);

        // Default version if DB is empty is 1
        match meta.pool.into_exec() {
            Exec::Pg(e) => {
                sqlx::query("UPDATE indexes SET configuration = NULL")
                    .execute(e)
                    .await?;
            }
            Exec::Sqlite(e) => {
                sqlx::query("UPDATE indexes SET configuration = NULL")
                    .execute(e)
                    .await?;
            }
        };
        let index = Index::get(&meta.pool, index.id).await?;
        assert_eq!(index.config::<TextConfig>()?.version, 1);

        Ok(())
    }
}
