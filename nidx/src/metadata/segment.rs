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

use super::{IndexId, MetadataDb, with_db};
use nidx_types::{SegmentMetadata, Seq};
use serde::{Deserialize, Serialize};
use sqlx::{
    Acquire, ColumnIndex, Decode, QueryBuilder, Row, Type,
    types::{JsonValue, time::PrimitiveDateTime},
};
use std::{future::Future, path::PathBuf};

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, sqlx::Type)]
#[sqlx(transparent)]
pub struct SegmentId(i64);
impl From<i64> for SegmentId {
    fn from(value: i64) -> Self {
        Self(value)
    }
}
impl SegmentId {
    pub fn storage_key(&self) -> object_store::path::Path {
        format!("segment/{}", self.0).into()
    }

    pub fn local_path(&self, index_id: &IndexId) -> PathBuf {
        format!("{}/{}", index_id.0, self.0).into()
    }

    pub(crate) fn sql(&self) -> i64 {
        self.0
    }
}

#[derive(Clone)]
pub struct Segment {
    pub id: SegmentId,
    pub index_id: IndexId,
    pub seq: Seq,
    pub records: i64,
    pub size_bytes: Option<i64>,
    pub merge_job_id: Option<i64>,
    index_metadata: JsonValue,
    pub delete_at: Option<PrimitiveDateTime>,
}

impl<'r, R: Row> sqlx::FromRow<'r, R> for Segment
where
    &'static str: ColumnIndex<R>,
    SegmentId: Type<R::Database> + Decode<'r, R::Database>,
    IndexId: Type<R::Database> + Decode<'r, R::Database>,
    i64: Type<R::Database> + Decode<'r, R::Database>,
    Option<i64>: Type<R::Database> + Decode<'r, R::Database>,
    JsonValue: Type<R::Database> + Decode<'r, R::Database>,
    Option<PrimitiveDateTime>: Type<R::Database> + Decode<'r, R::Database>,
{
    fn from_row(row: &'r R) -> sqlx::Result<Self> {
        let seq: i64 = row.try_get("seq")?;
        Ok(Self {
            id: row.try_get("id")?,
            index_id: row.try_get("index_id")?,
            seq: seq.into(),
            records: row.try_get("records")?,
            size_bytes: row.try_get("size_bytes")?,
            merge_job_id: row.try_get("merge_job_id")?,
            index_metadata: row.try_get("index_metadata")?,
            delete_at: row.try_get("delete_at")?,
        })
    }
}

pub struct NewSegment {
    pub(crate) records: i64,
    pub(crate) index_metadata: JsonValue,
}

impl<M: Serialize> From<SegmentMetadata<M>> for NewSegment {
    fn from(value: SegmentMetadata<M>) -> Self {
        Self {
            records: value.records as i64,
            index_metadata: serde_json::to_value(&value.index_metadata).unwrap(),
        }
    }
}

impl Segment {
    pub fn create<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        index_id: IndexId,
        seq: Seq,
        records: i64,
        index_metadata: JsonValue,
    ) -> impl Future<Output = sqlx::Result<Segment>> + Send + 'a {
        async move {
            with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new(
                    "INSERT INTO segments (index_id, seq, records, index_metadata, delete_at) VALUES (",
                );
                qb.push_bind(index_id)
                    .push(", ")
                    .push_bind(i64::from(&seq))
                    .push(", ")
                    .push_bind(records)
                    .push(", ")
                    .push_bind(index_metadata)
                    .push(", ");
                Db::push_now_offset(&mut qb, 300);
                qb.push(") RETURNING id, index_id, seq, records, size_bytes, merge_job_id, index_metadata, delete_at");
                qb.build_query_as::<Segment>().fetch_one(conn).await
            })
        }
    }

    pub fn mark_ready<'a, 'c, DB: MetadataDb>(
        &'a self,
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        size_bytes: i64,
    ) -> impl Future<Output = sqlx::Result<()>> + Send + 'a {
        async move {
            let id = self.id;
            with_db!(DB, meta, |_Db, conn| {
                sqlx::query("UPDATE segments SET delete_at = NULL, size_bytes = $1 WHERE id = $2")
                    .bind(size_bytes)
                    .bind(id)
                    .execute(conn)
                    .await?;
                Ok(())
            })
        }
    }

    pub fn mark_delete_by_index<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        index_id: IndexId,
    ) -> impl Future<Output = sqlx::Result<()>> + Send + 'a {
        async move {
            with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new("UPDATE segments SET delete_at = ");
                Db::push_now_offset(&mut qb, 300);
                qb.push(" WHERE index_id = ").push_bind(index_id);
                qb.build().execute(conn).await?;
                Ok(())
            })
        }
    }

    /// Lists segments marked as deleted, i.e., segments that can be deleted
    pub fn marked_as_deleted<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<Vec<SegmentId>>> + Send + 'a {
        async move {
            with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new(
                    "SELECT segments.id
                     FROM segments
                     LEFT JOIN indexes ON segments.index_id = indexes.id
                     WHERE segments.delete_at < ",
                );
                Db::push_now(&mut qb);
                qb.push(" OR indexes.deleted_at IS NOT NULL");
                qb.build_query_scalar().fetch_all(conn).await
            })
        }
    }

    pub fn mark_many_for_deletion<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        segment_ids: &'a [SegmentId],
    ) -> impl Future<Output = sqlx::Result<()>> + Send + 'a {
        async move {
            if segment_ids.is_empty() {
                return Ok(());
            }
            let ids: Vec<i64> = segment_ids.iter().map(SegmentId::sql).collect();
            let expected = ids.len() as u64;
            let affected = with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new("UPDATE segments SET delete_at = ");
                Db::push_now_offset(&mut qb, 300);
                qb.push(" WHERE id");
                Db::push_in_i64(&mut qb, ids);
                qb.build().execute(conn).await?.rows_affected()
            });
            if affected != expected {
                Err(sqlx::Error::RowNotFound)
            } else {
                Ok(())
            }
        }
    }

    pub fn delete_many<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        segment_ids: &'a [SegmentId],
    ) -> impl Future<Output = sqlx::Result<()>> + Send + 'a {
        async move {
            if segment_ids.is_empty() {
                return Ok(());
            }
            let ids: Vec<i64> = segment_ids.iter().map(SegmentId::sql).collect();
            let expected = ids.len() as u64;
            let affected = with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new("DELETE FROM segments WHERE id");
                Db::push_in_i64(&mut qb, ids);
                qb.build().execute(conn).await?.rows_affected()
            });
            if affected != expected {
                Err(sqlx::Error::RowNotFound)
            } else {
                Ok(())
            }
        }
    }

    pub fn select_many<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        segment_ids: &'a [SegmentId],
    ) -> impl Future<Output = sqlx::Result<Vec<Segment>>> + Send + 'a {
        async move {
            if segment_ids.is_empty() {
                return Ok(Vec::new());
            }
            let ids: Vec<i64> = segment_ids.iter().map(SegmentId::sql).collect();
            with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new(
                    "SELECT id, index_id, seq, records, size_bytes, merge_job_id, index_metadata, delete_at
                     FROM segments WHERE id",
                );
                Db::push_in_i64(&mut qb, ids);
                qb.build_query_as::<Segment>().fetch_all(conn).await
            })
        }
    }

    pub fn in_index<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        index_id: IndexId,
    ) -> impl Future<Output = sqlx::Result<Vec<Segment>>> + Send + 'a {
        async move {
            with_db!(DB, meta, |Db, conn| {
                sqlx::query_as::<Db, Segment>(
                    "SELECT id, index_id, seq, records, size_bytes, merge_job_id, index_metadata, delete_at
                     FROM segments
                     WHERE index_id = $1 AND delete_at IS NULL
                     ORDER BY seq ASC, id ASC",
                )
                .bind(index_id)
                .fetch_all(conn)
                .await
            })
        }
    }

    pub fn in_indexes<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        indexes: &'a [IndexId],
    ) -> impl Future<Output = sqlx::Result<Vec<Segment>>> + Send + 'a {
        async move {
            if indexes.is_empty() {
                return Ok(Vec::new());
            }
            let ids: Vec<i64> = indexes.iter().map(IndexId::sql).collect();
            with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new(
                    "SELECT id, index_id, seq, records, size_bytes, merge_job_id, index_metadata, delete_at
                     FROM segments
                     WHERE index_id",
                );
                Db::push_in_i64(&mut qb, ids);
                qb.push(" AND delete_at IS NULL");
                qb.build_query_as::<Segment>().fetch_all(conn).await
            })
        }
    }

    pub fn in_merge_job<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        merge_job_id: i64,
    ) -> impl Future<Output = sqlx::Result<Vec<Segment>>> + Send + 'a {
        async move {
            with_db!(DB, meta, |Db, conn| {
                sqlx::query_as::<Db, Segment>(
                    "SELECT id, index_id, seq, records, size_bytes, merge_job_id, index_metadata, delete_at
                     FROM segments
                     WHERE merge_job_id = $1
                     ORDER BY seq ASC",
                )
                .bind(merge_job_id)
                .fetch_all(conn)
                .await
            })
        }
    }

    pub fn metadata<T: for<'de> Deserialize<'de>>(&self, path: PathBuf) -> SegmentMetadata<T> {
        let metadata = serde_json::from_value(self.index_metadata.clone()).unwrap();
        SegmentMetadata {
            path,
            records: self.records as usize,
            index_metadata: metadata,
        }
    }
}
