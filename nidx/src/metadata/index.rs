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
    self, Executor, Postgres,
    types::{JsonValue, time::PrimitiveDateTime},
};
use uuid::Uuid;

use super::segment::Segment;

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

#[derive(Clone)]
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
        meta: impl Executor<'_, Database = Postgres>,
        shard_id: Uuid,
        name: &str,
        config: IndexConfig,
    ) -> Result<Index, anyhow::Error> {
        let kind = config.kind();
        let json_config = serde_json::to_value(&config)?;
        let inserted = sqlx::query!(
            r#"INSERT INTO indexes (shard_id, kind, name, configuration)
               VALUES ($1, $2, $3, $4)
               RETURNING id AS "id: IndexId", updated_at"#,
            shard_id,
            kind as IndexKind,
            name,
            json_config,
        )
        .fetch_one(meta)
        .await?;
        Ok(Index {
            id: inserted.id,
            shard_id,
            kind,
            name: name.to_owned(),
            configuration: json_config,
            updated_at: inserted.updated_at,
            deleted_at: None,
        })
    }

    pub async fn get(meta: impl Executor<'_, Database = Postgres>, id: IndexId) -> sqlx::Result<Index> {
        sqlx::query_as!(
            Index,
            r#"SELECT id, shard_id, kind as "kind: IndexKind", name, configuration, updated_at, deleted_at
               FROM indexes
               WHERE id = $1 AND deleted_at IS NULL"#,
            id as IndexId
        )
        .fetch_one(meta)
        .await
    }

    pub async fn get_many(meta: impl Executor<'_, Database = Postgres>, ids: &[&IndexId]) -> sqlx::Result<Vec<Index>> {
        sqlx::query_as!(
            Index,
            r#"SELECT id, shard_id, kind as "kind: IndexKind", name, configuration, updated_at, deleted_at
               FROM indexes
               WHERE id = ANY($1) AND deleted_at IS NULL"#,
            ids as &[&IndexId]
        )
        .fetch_all(meta)
        .await
    }

    pub async fn find(
        meta: impl Executor<'_, Database = Postgres>,
        shard_id: Uuid,
        kind: IndexKind,
        name: &str,
    ) -> sqlx::Result<Index> {
        sqlx::query_as!(
            Index,
            r#"SELECT id, shard_id, kind as "kind: IndexKind", name, configuration, updated_at, deleted_at
               FROM indexes
               WHERE shard_id = $1 AND kind = $2 AND name = $3 AND deleted_at IS NULL"#,
            shard_id,
            kind as IndexKind,
            name
        )
        .fetch_one(meta)
        .await
    }

    pub async fn for_shard(meta: impl Executor<'_, Database = Postgres>, shard_id: Uuid) -> sqlx::Result<Vec<Index>> {
        sqlx::query_as!(
            Index,
            r#"SELECT id, shard_id, kind as "kind: IndexKind", name, configuration, updated_at, deleted_at
               FROM indexes
               WHERE shard_id = $1 AND deleted_at IS NULL"#,
            shard_id
        )
        .fetch_all(meta)
        .await
    }

    pub async fn for_shard_for_share(
        meta: impl Executor<'_, Database = Postgres>,
        shard_id: Uuid,
    ) -> sqlx::Result<Vec<Index>> {
        sqlx::query_as!(
            Index,
            r#"SELECT id, shard_id, kind as "kind: IndexKind", name, configuration, updated_at, deleted_at
               FROM indexes
               WHERE shard_id = $1 AND deleted_at IS NULL
               ORDER BY id
               FOR SHARE"#,
            shard_id
        )
        .fetch_all(meta)
        .await
    }

    pub async fn clone_to_shard(
        &self,
        meta: impl Executor<'_, Database = Postgres>,
        target_shard_id: Uuid,
    ) -> sqlx::Result<Index> {
        let inserted = sqlx::query!(
            r#"INSERT INTO indexes (shard_id, kind, name, configuration)
               VALUES ($1, $2, $3, $4)
               RETURNING id AS "id: IndexId", updated_at"#,
            target_shard_id,
            self.kind as IndexKind,
            &self.name,
            &self.configuration,
        )
        .fetch_one(meta)
        .await?;
        Ok(Index {
            id: inserted.id,
            shard_id: target_shard_id,
            kind: self.kind,
            name: self.name.clone(),
            configuration: self.configuration.clone(),
            updated_at: inserted.updated_at,
            deleted_at: None,
        })
    }

    pub async fn for_shards(
        meta: impl Executor<'_, Database = Postgres>,
        shard_ids: &[Uuid],
    ) -> sqlx::Result<Vec<Index>> {
        sqlx::query_as!(
            Index,
            r#"SELECT id, shard_id, kind as "kind: IndexKind", name, configuration, updated_at, deleted_at
               FROM indexes
               WHERE shard_id = ANY($1) AND deleted_at IS NULL"#,
            shard_ids
        )
        .fetch_all(meta)
        .await
    }

    /// Mark indexes as updated. If there is a transaction already updating the index (holding a lock), it will skip
    /// the update since it's already being updated by another transaction. This means this function should be called
    /// after the changes it made are committed, in another transaction.
    pub async fn updated_many(meta: impl Executor<'_, Database = Postgres>, index_id: &[IndexId]) -> sqlx::Result<()> {
        sqlx::query!(
            "UPDATE indexes SET updated_at = NOW() WHERE id IN (
                SELECT id FROM indexes WHERE id = ANY ($1) FOR NO KEY UPDATE SKIP LOCKED
            )",
            index_id as &[IndexId]
        )
        .execute(meta)
        .await?;
        Ok(())
    }

    pub async fn update_config(
        meta: impl Executor<'_, Database = Postgres>,
        index_id: &IndexId,
        config: IndexConfig,
    ) -> Result<(), anyhow::Error> {
        let json_config = serde_json::to_value(&config)?;
        sqlx::query!(
            "UPDATE indexes SET configuration = $1, updated_at = NOW() WHERE id = $2",
            json_config,
            index_id as &IndexId,
        )
        .execute(meta)
        .await?;
        Ok(())
    }

    pub async fn recently_updated(
        meta: impl Executor<'_, Database = Postgres>,
        shards: &Vec<Uuid>,
        newer_than: PrimitiveDateTime,
    ) -> sqlx::Result<Vec<Index>> {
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
        .fetch_all(meta)
        .await
    }

    pub async fn mark_delete(&self, meta: impl Executor<'_, Database = Postgres>) -> sqlx::Result<()> {
        sqlx::query!(
            "UPDATE indexes SET deleted_at = NOW(), name = name || '-deleted-' || gen_random_uuid() WHERE id = $1",
            self.id as IndexId
        )
        .execute(meta)
        .await?;
        Ok(())
    }

    pub async fn delete(&self, meta: impl Executor<'_, Database = Postgres>) -> sqlx::Result<()> {
        sqlx::query!("DELETE FROM indexes WHERE id = $1", self.id as IndexId)
            .execute(meta)
            .await?;
        Ok(())
    }

    pub async fn marked_to_delete(meta: impl Executor<'_, Database = Postgres>) -> sqlx::Result<Vec<Index>> {
        sqlx::query_as!(
            Index,
            r#"SELECT id, shard_id, kind as "kind: IndexKind", name, configuration, updated_at, deleted_at
               FROM indexes
               WHERE deleted_at IS NOT NULL"#,
        )
        .fetch_all(meta)
        .await
    }

    pub async fn segments(&self, meta: impl Executor<'_, Database = Postgres>) -> sqlx::Result<Vec<Segment>> {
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

    use crate::{
        NidxMetadata,
        metadata::{Index, IndexConfig, Shard},
    };

    #[sqlx::test]
    async fn test_text_config(pool: sqlx::PgPool) -> anyhow::Result<()> {
        let meta = NidxMetadata::new_with_pool(pool).await.unwrap();

        // Default version for new indexes is 4
        let shard = Shard::create(&meta.pool, Uuid::new_v4()).await.unwrap();
        let index = Index::create(&meta.pool, shard.id, "multilingual", IndexConfig::new_text())
            .await
            .unwrap();
        assert_eq!(index.config::<TextConfig>()?.version, 5);

        // Default version if DB is empty is 1
        sqlx::query("UPDATE indexes SET configuration = NULL")
            .execute(&meta.pool)
            .await?;
        let index = Index::get(&meta.pool, index.id).await?;
        assert_eq!(index.config::<TextConfig>()?.version, 1);

        Ok(())
    }
}
