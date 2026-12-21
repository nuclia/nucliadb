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

use std::{collections::HashMap, future::Future};

use sqlx::{Acquire, ColumnIndex, Decode, QueryBuilder, Row, Type, types::time::PrimitiveDateTime};
use uuid::Uuid;

use super::{MetadataDb, index::*, with_db};

pub struct Shard {
    pub id: Uuid,
    pub kbid: Uuid,
    pub deleted_at: Option<PrimitiveDateTime>,
}

impl<'r, R: Row> sqlx::FromRow<'r, R> for Shard
where
    &'static str: ColumnIndex<R>,
    Uuid: Type<R::Database> + Decode<'r, R::Database>,
    Option<PrimitiveDateTime>: Type<R::Database> + Decode<'r, R::Database>,
{
    fn from_row(row: &'r R) -> sqlx::Result<Self> {
        Ok(Self {
            id: row.try_get("id")?,
            kbid: row.try_get("kbid")?,
            deleted_at: row.try_get("deleted_at")?,
        })
    }
}

pub struct IndexStats {
    pub records: i64,
    pub size_bytes: i64,
}

pub struct UpdatedStorageStats {
    pub kbid: Uuid,
    pub fields: i64,
    pub paragraphs: i64,
    pub bytes: i64,
    pub last_update: PrimitiveDateTime,
}

impl<'r, R: Row> sqlx::FromRow<'r, R> for UpdatedStorageStats
where
    &'static str: ColumnIndex<R>,
    Uuid: Type<R::Database> + Decode<'r, R::Database>,
    i64: Type<R::Database> + Decode<'r, R::Database>,
    PrimitiveDateTime: Type<R::Database> + Decode<'r, R::Database>,
{
    fn from_row(row: &'r R) -> sqlx::Result<Self> {
        Ok(Self {
            kbid: row.try_get("kbid")?,
            fields: row.try_get("fields")?,
            paragraphs: row.try_get("paragraphs")?,
            bytes: row.try_get("bytes")?,
            last_update: row.try_get("last_update")?,
        })
    }
}

impl Shard {
    pub fn create<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        kbid: Uuid,
    ) -> impl Future<Output = sqlx::Result<Shard>> + Send + 'a {
        async move {
            let id = Uuid::new_v4();
            with_db!(DB, meta, |Db, conn| {
                sqlx::query_as::<Db, Shard>(
                    "INSERT INTO shards (id, kbid) VALUES ($1, $2) RETURNING id, kbid, deleted_at",
                )
                .bind(id)
                .bind(kbid)
                .fetch_one(conn)
                .await
            })
        }
    }

    pub fn get<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        id: Uuid,
    ) -> impl Future<Output = sqlx::Result<Shard>> + Send + 'a {
        async move {
            with_db!(DB, meta, |Db, conn| {
                sqlx::query_as::<Db, Shard>(
                    "SELECT id, kbid, deleted_at FROM shards WHERE id = $1 AND deleted_at IS NULL",
                )
                .bind(id)
                .fetch_one(conn)
                .await
            })
        }
    }

    pub fn exist_many<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        ids: &'a [Uuid],
    ) -> impl Future<Output = sqlx::Result<Vec<Uuid>>> + Send + 'a {
        async move {
            if ids.is_empty() {
                return Ok(Vec::new());
            }
            let ids = ids.to_vec();
            with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new("SELECT id FROM shards WHERE id");
                Db::push_in_uuids(&mut qb, ids);
                qb.push(" AND deleted_at IS NULL");
                qb.build_query_scalar().fetch_all(conn).await
            })
        }
    }

    pub fn mark_delete<'a, 'c, DB: MetadataDb>(
        &'a self,
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<()>> + Send + 'a {
        async move {
            let id = self.id;
            with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new("UPDATE shards SET deleted_at = ");
                Db::push_now(&mut qb);
                qb.push(" WHERE id = ").push_bind(id);
                qb.build().execute(conn).await?;
                Ok(())
            })
        }
    }

    pub fn indexes<'a, 'c, DB: MetadataDb>(
        &'a self,
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<Vec<Index>>> + Send + 'a {
        async move {
            let id = self.id;
            with_db!(DB, meta, |Db, conn| {
                sqlx::query_as::<Db, Index>(
                    "SELECT id, shard_id, kind, name, configuration, updated_at, deleted_at
                     FROM indexes WHERE shard_id = $1",
                )
                .bind(id)
                .fetch_all(conn)
                .await
            })
        }
    }

    pub fn stats<'a, 'c, DB: MetadataDb>(
        &'a self,
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<HashMap<IndexKind, IndexStats>>> + Send + 'a {
        async move {
            let id = self.id;
            let rows: Vec<(IndexKind, i64, i64)> = with_db!(DB, meta, |_Db, conn| {
                sqlx::query_as(
                    "SELECT
                         kind,
                         CAST(SUM(records) AS BIGINT) AS records,
                         CAST(SUM(size_bytes) AS BIGINT) AS size_bytes
                     FROM indexes
                     JOIN segments ON index_id = indexes.id
                     WHERE shard_id = $1
                     AND indexes.deleted_at IS NULL
                     AND segments.delete_at IS NULL
                     GROUP BY kind",
                )
                .bind(id)
                .fetch_all(conn)
                .await?
            });

            let mut stats = HashMap::new();
            for (kind, records, size_bytes) in rows {
                stats.insert(kind, IndexStats { records, size_bytes });
            }

            Ok(stats)
        }
    }

    pub fn list_ids<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<Vec<Uuid>>> + Send + 'a {
        async move {
            with_db!(DB, meta, |_Db, conn| {
                sqlx::query_scalar("SELECT id FROM shards WHERE deleted_at IS NULL")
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
                    "DELETE FROM shards
                     WHERE (
                         deleted_at IS NOT NULL
                         AND NOT EXISTS(SELECT 1 FROM indexes WHERE shard_id = shards.id)
                     )",
                )
                .execute(conn)
                .await?;
                Ok(())
            })
        }
    }

    pub fn updated_storage_stats<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        last_updated: PrimitiveDateTime,
    ) -> impl Future<Output = sqlx::Result<Vec<UpdatedStorageStats>>> + Send + 'a {
        async move {
            with_db!(DB, meta, |Db, conn| {
                sqlx::query_as::<Db, UpdatedStorageStats>(
                    "SELECT
                         shards.kbid,
                         CAST(COALESCE(SUM(records) FILTER (WHERE kind = 'text'), 0) AS BIGINT) AS fields,
                         CAST(COALESCE(SUM(records) FILTER (WHERE kind = 'paragraph'), 0) AS BIGINT) AS paragraphs,
                         CAST(COALESCE(SUM(size_bytes), 0) AS BIGINT) AS bytes,
                         MAX(updated_at) AS last_update
                     FROM segments
                     JOIN indexes ON segments.index_id = indexes.id
                     JOIN shards ON indexes.shard_id = shards.id
                     WHERE shards.id IN (SELECT shard_id FROM indexes WHERE updated_at > $1)
                     GROUP BY shards.kbid",
                )
                .bind(last_updated)
                .fetch_all(conn)
                .await
            })
        }
    }
}
