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

use std::{any::TypeId, future::Future, path::PathBuf, time::Duration};

use anyhow::anyhow;
use nidx_relation::RelationConfig;
use nidx_text::TextConfig;
use nidx_vector::config::VectorConfig;
use serde::{Deserialize, Serialize};
use serde_json::Map;
use sqlx::{
    self, Acquire, ColumnIndex, Decode, QueryBuilder, Row, Type,
    types::{JsonValue, time::PrimitiveDateTime},
};
use uuid::Uuid;

use super::{MetadataDb, segment::Segment, with_db};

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

impl<'r, R: Row> sqlx::FromRow<'r, R> for Index
where
    &'static str: ColumnIndex<R>,
    IndexId: Type<R::Database> + Decode<'r, R::Database>,
    Uuid: Type<R::Database> + Decode<'r, R::Database>,
    IndexKind: Type<R::Database> + Decode<'r, R::Database>,
    String: Type<R::Database> + Decode<'r, R::Database>,
    Option<JsonValue>: Type<R::Database> + Decode<'r, R::Database>,
    PrimitiveDateTime: Type<R::Database> + Decode<'r, R::Database>,
    Option<PrimitiveDateTime>: Type<R::Database> + Decode<'r, R::Database>,
{
    fn from_row(row: &'r R) -> sqlx::Result<Self> {
        let configuration: Option<JsonValue> = row.try_get("configuration")?;
        Ok(Self {
            id: row.try_get("id")?,
            shard_id: row.try_get("shard_id")?,
            kind: row.try_get("kind")?,
            name: row.try_get("name")?,
            configuration: configuration.unwrap_or(JsonValue::Null),
            updated_at: row.try_get("updated_at")?,
            deleted_at: row.try_get("deleted_at")?,
        })
    }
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
    pub fn create<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        shard_id: Uuid,
        name: &'a str,
        config: IndexConfig,
    ) -> impl Future<Output = Result<Index, anyhow::Error>> + Send + 'a {
        async move {
            let kind = config.kind();
            let json_config = serde_json::to_value(&config)?;
            let (id, updated_at): (IndexId, PrimitiveDateTime) = with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new(
                    "INSERT INTO indexes (shard_id, kind, name, configuration, updated_at) VALUES (",
                );
                qb.push_bind(shard_id)
                    .push(", ")
                    .push_bind(kind)
                    .push(", ")
                    .push_bind(name)
                    .push(", ")
                    .push_bind(&json_config)
                    .push(", ");
                Db::push_now(&mut qb);
                qb.push(") RETURNING id, updated_at");
                qb.build_query_as().fetch_one(conn).await?
            });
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
    }

    pub fn get<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        id: IndexId,
    ) -> impl Future<Output = sqlx::Result<Index>> + Send + 'a {
        async move {
            with_db!(DB, meta, |Db, conn| {
                sqlx::query_as::<Db, Index>(
                    "SELECT id, shard_id, kind, name, configuration, updated_at, deleted_at
                     FROM indexes
                     WHERE id = $1 AND deleted_at IS NULL",
                )
                .bind(id)
                .fetch_one(conn)
                .await
            })
        }
    }

    pub fn get_many<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        ids: &'a [&'a IndexId],
    ) -> impl Future<Output = sqlx::Result<Vec<Index>>> + Send + 'a {
        async move {
            if ids.is_empty() {
                return Ok(Vec::new());
            }
            let ids: Vec<i64> = ids.iter().map(|id| id.sql()).collect();
            with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new(
                    "SELECT id, shard_id, kind, name, configuration, updated_at, deleted_at
                     FROM indexes
                     WHERE id",
                );
                Db::push_in_i64(&mut qb, ids);
                qb.push(" AND deleted_at IS NULL");
                qb.build_query_as::<Index>().fetch_all(conn).await
            })
        }
    }

    pub fn find<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        shard_id: Uuid,
        kind: IndexKind,
        name: &'a str,
    ) -> impl Future<Output = sqlx::Result<Index>> + Send + 'a {
        async move {
            with_db!(DB, meta, |Db, conn| {
                sqlx::query_as::<Db, Index>(
                    "SELECT id, shard_id, kind, name, configuration, updated_at, deleted_at
                     FROM indexes
                     WHERE shard_id = $1 AND kind = $2 AND name = $3 AND deleted_at IS NULL",
                )
                .bind(shard_id)
                .bind(kind)
                .bind(name)
                .fetch_one(conn)
                .await
            })
        }
    }

    pub fn for_shard<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        shard_id: Uuid,
    ) -> impl Future<Output = sqlx::Result<Vec<Index>>> + Send + 'a {
        async move {
            with_db!(DB, meta, |Db, conn| {
                sqlx::query_as::<Db, Index>(
                    "SELECT id, shard_id, kind, name, configuration, updated_at, deleted_at
                     FROM indexes
                     WHERE shard_id = $1 AND deleted_at IS NULL",
                )
                .bind(shard_id)
                .fetch_all(conn)
                .await
            })
        }
    }

    pub fn for_shards<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        shard_ids: &'a [Uuid],
    ) -> impl Future<Output = sqlx::Result<Vec<Index>>> + Send + 'a {
        async move {
            if shard_ids.is_empty() {
                return Ok(Vec::new());
            }
            let shard_ids = shard_ids.to_vec();
            with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new(
                    "SELECT id, shard_id, kind, name, configuration, updated_at, deleted_at
                     FROM indexes
                     WHERE shard_id",
                );
                Db::push_in_uuids(&mut qb, shard_ids);
                qb.push(" AND deleted_at IS NULL");
                qb.build_query_as::<Index>().fetch_all(conn).await
            })
        }
    }

    /// Mark indexes as updated. If there is a transaction already updating the index (holding a lock), it will skip
    /// the update since it's already being updated by another transaction. This means this function should be called
    /// after the changes it made are committed, in another transaction.
    pub fn updated_many<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        index_id: &'a [IndexId],
    ) -> impl Future<Output = sqlx::Result<()>> + Send + 'a {
        async move {
            let mut conn = meta.acquire().await?;
            DB::index_updated_many(&mut *conn, index_id).await
        }
    }

    pub fn update_config<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        index_id: &'a IndexId,
        config: IndexConfig,
    ) -> impl Future<Output = Result<(), anyhow::Error>> + Send + 'a {
        async move {
            let json_config = serde_json::to_value(&config)?;
            let index_id = *index_id;
            with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new("UPDATE indexes SET configuration = ");
                qb.push_bind(json_config).push(", updated_at = ");
                Db::push_now(&mut qb);
                qb.push(" WHERE id = ").push_bind(index_id);
                qb.build().execute(conn).await?;
            });
            Ok(())
        }
    }

    pub fn recently_updated<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        shards: &'a [Uuid],
        newer_than: PrimitiveDateTime,
    ) -> impl Future<Output = sqlx::Result<Vec<Index>>> + Send + 'a {
        async move {
            if shards.is_empty() {
                return Ok(Vec::new());
            }
            let shards = shards.to_vec();
            with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new(
                    "SELECT id, shard_id, kind, name, configuration, updated_at, deleted_at
                     FROM indexes
                     WHERE shard_id",
                );
                Db::push_in_uuids(&mut qb, shards);
                qb.push(" AND updated_at > ")
                    .push_bind(newer_than)
                    .push(" AND deleted_at IS NULL ORDER BY updated_at");
                qb.build_query_as::<Index>().fetch_all(conn).await
            })
        }
    }

    pub fn for_shards_by_kind_for_update<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        shard_ids: &'a [Uuid],
        kind: IndexKind,
    ) -> impl Future<Output = sqlx::Result<Vec<Index>>> + Send + 'a {
        async move {
            let mut conn = meta.acquire().await?;
            DB::indexes_for_shards_by_kind_for_update(&mut *conn, shard_ids, kind).await
        }
    }

    pub fn sync_delay<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        selected_shards: &'a [Uuid],
        last_updated_at: PrimitiveDateTime,
        failed_index_ids: &'a [IndexId],
    ) -> impl Future<Output = sqlx::Result<Duration>> + Send + 'a {
        async move {
            let mut conn = meta.acquire().await?;
            DB::sync_delay(&mut *conn, selected_shards, last_updated_at, failed_index_ids).await
        }
    }

    pub fn mark_delete<'a, 'c, DB: MetadataDb>(
        &'a self,
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<()>> + Send + 'a {
        async move {
            let suffix = format!("-deleted-{}", Uuid::new_v4());
            let id = self.id;
            with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new("UPDATE indexes SET deleted_at = ");
                Db::push_now(&mut qb);
                qb.push(", name = name || ")
                    .push_bind(suffix)
                    .push(" WHERE id = ")
                    .push_bind(id);
                qb.build().execute(conn).await?;
                Ok(())
            })
        }
    }

    pub fn delete<'a, 'c, DB: MetadataDb>(
        &'a self,
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<()>> + Send + 'a {
        async move {
            let id = self.id;
            with_db!(DB, meta, |_Db, conn| {
                sqlx::query("DELETE FROM indexes WHERE id = $1")
                    .bind(id)
                    .execute(conn)
                    .await?;
                Ok(())
            })
        }
    }

    pub fn marked_to_delete<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<Vec<Index>>> + Send + 'a {
        async move {
            with_db!(DB, meta, |Db, conn| {
                sqlx::query_as::<Db, Index>(
                    "SELECT id, shard_id, kind, name, configuration, updated_at, deleted_at
                     FROM indexes
                     WHERE deleted_at IS NOT NULL",
                )
                .fetch_all(conn)
                .await
            })
        }
    }

    pub fn purge_deleted<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<()>> + Send + 'a {
        async move {
            with_db!(DB, meta, |_Db, conn| {
                sqlx::query(
                    "DELETE FROM indexes
                     WHERE (
                         deleted_at IS NOT NULL
                         AND NOT EXISTS(SELECT 1 FROM segments WHERE index_id = indexes.id)
                         AND NOT EXISTS(SELECT 1 FROM deletions WHERE index_id = indexes.id)
                     )",
                )
                .execute(conn)
                .await?;
                Ok(())
            })
        }
    }

    pub fn segments<'a, 'c, DB: MetadataDb>(
        &'a self,
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<Vec<Segment>>> + Send + 'a {
        Segment::in_index(meta, self.id)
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
