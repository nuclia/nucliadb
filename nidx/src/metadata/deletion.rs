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
use std::future::Future;

use sqlx::{self, Acquire};

use nidx_types::Seq;

use super::{IndexId, MetadataDb, with_db};

pub struct Deletion {
    pub index_id: IndexId,
    pub seq: Seq,
    pub keys: Vec<String>,
}

impl Deletion {
    pub fn create<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        index_id: IndexId,
        seq: Seq,
        keys: &'a [String],
    ) -> impl Future<Output = Result<Deletion, sqlx::Error>> + Send + 'a {
        async move {
            let mut conn = meta.acquire().await?;
            DB::create_deletion(&mut *conn, index_id, seq, keys).await
        }
    }

    pub fn for_index_and_seq<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        index_id: IndexId,
        seq: Seq,
    ) -> impl Future<Output = Result<Vec<Deletion>, sqlx::Error>> + Send + 'a {
        async move {
            let mut conn = meta.acquire().await?;
            DB::deletions_for_index_and_seq(&mut *conn, index_id, seq).await
        }
    }

    /// Purge deletions that don't apply to any active segment and won't apply to any
    /// segment pending to process.
    pub fn purge_obsolete<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
        oldest_pending_seq: i64,
    ) -> impl Future<Output = sqlx::Result<()>> + Send + 'a {
        async move {
            with_db!(DB, meta, |_Db, conn| {
                sqlx::query(
                    "DELETE FROM deletions
                     WHERE seq <= $1
                     AND seq <= (
                         SELECT MIN(seq) FROM segments
                         WHERE segments.index_id = deletions.index_id
                         AND segments.delete_at IS NULL
                     )",
                )
                .bind(oldest_pending_seq)
                .execute(conn)
                .await?;
                Ok(())
            })
        }
    }

    /// Purge deletions for indexes marked to delete.
    pub fn purge_for_deleted_indexes<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<()>> + Send + 'a {
        async move {
            with_db!(DB, meta, |_Db, conn| {
                sqlx::query(
                    "DELETE FROM deletions WHERE index_id IN (SELECT id FROM indexes WHERE deleted_at IS NOT NULL)",
                )
                .execute(conn)
                .await?;
                Ok(())
            })
        }
    }
}
