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
use nidx_types::Seq;

use super::IndexId;
use super::db::{Exec, IntoExec};
#[cfg(feature = "sqlite")]
use super::sqlite;

#[derive(sqlx::FromRow)]
pub struct Deletion {
    pub index_id: IndexId,
    #[sqlx(try_from = "i64")]
    pub seq: Seq,
    /// Stored as a JSON array in SQLite
    #[sqlx(json)]
    pub keys: Vec<String>,
}

impl Deletion {
    pub async fn create(
        meta: impl IntoExec<'_>,
        index_id: IndexId,
        seq: Seq,
        keys: &[String],
    ) -> Result<Deletion, sqlx::Error> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_as!(
                    Deletion,
                    "INSERT INTO deletions (index_id, seq, keys) VALUES ($1, $2, $3) RETURNING *",
                    index_id as IndexId,
                    i64::from(&seq),
                    keys
                )
                .fetch_one(e)
                .await
            }
            #[cfg(feature = "sqlite")]
            Exec::Sqlite(e) => {
                sqlx::query_as(sqlite::deletion::CREATE)
                    .bind(index_id)
                    .bind(i64::from(&seq))
                    .bind(sqlx::types::Json(keys))
                    .fetch_one(e)
                    .await
            }
        }
    }

    pub async fn for_index_and_seq(
        meta: impl IntoExec<'_>,
        index_id: IndexId,
        seq: Seq,
    ) -> Result<Vec<Deletion>, sqlx::Error> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_as!(
                    Deletion,
                    "SELECT * FROM deletions WHERE index_id = $1 AND seq <= $2 ORDER BY seq ASC",
                    index_id as IndexId,
                    i64::from(&seq)
                )
                .fetch_all(e)
                .await
            }
            #[cfg(feature = "sqlite")]
            Exec::Sqlite(e) => {
                sqlx::query_as(sqlite::deletion::FOR_INDEX_AND_SEQ)
                    .bind(index_id)
                    .bind(i64::from(&seq))
                    .fetch_all(e)
                    .await
            }
        }
    }
}
