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

// Metadata query methods return explicit `impl Future + Send` to avoid rustc's
// higher-ranked lifetime `Send` bug with `sqlx::Acquire` (sqlx#1015).
#![allow(clippy::manual_async_fn)]

mod deletion;
mod dialect;
mod index;
mod index_request;
mod merge_job;
mod segment;
mod shard;
#[cfg(test)]
mod tests;

pub use deletion::*;
pub use dialect::*;
pub use index::*;
pub use index_request::*;
pub use merge_job::*;
pub use segment::*;
pub use shard::*;
pub use sqlx::Postgres;
#[cfg(feature = "sqlite")]
pub use sqlx::Sqlite;

use crate::settings::MetadataSettings;

pub struct NidxMetadata<DB: MetadataDb = sqlx::Postgres> {
    pub pool: sqlx::Pool<DB>,
}

impl<DB: MetadataDb> Clone for NidxMetadata<DB> {
    fn clone(&self) -> Self {
        Self {
            pool: self.pool.clone(),
        }
    }
}

impl<DB: MetadataDb> std::fmt::Debug for NidxMetadata<DB> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NidxMetadata").field("pool", &self.pool).finish()
    }
}

impl<DB: MetadataDb> NidxMetadata<DB> {
    pub async fn new(settings: &MetadataSettings) -> sqlx::Result<Self> {
        let pool = DB::connect_pool(settings).await?;

        if !settings.disable_migrations {
            DB::run_migrations(&pool).await?;
        }

        Ok(NidxMetadata { pool })
    }

    pub async fn new_with_pool(pool: sqlx::Pool<DB>) -> sqlx::Result<Self> {
        DB::run_migrations(&pool).await?;
        Ok(NidxMetadata { pool })
    }

    pub async fn transaction(&self) -> sqlx::Result<sqlx::Transaction<'_, DB>> {
        DB::begin_write_transaction(&self.pool).await
    }

    pub async fn read_snapshot(&self) -> sqlx::Result<sqlx::Transaction<'_, DB>> {
        DB::begin_read_snapshot(&self.pool).await
    }

    pub fn pg_pool(&self) -> anyhow::Result<&sqlx::PgPool> {
        DB::as_pg_pool(&self.pool).ok_or_else(|| {
            anyhow::anyhow!("Shard import/export is only supported with the PostgreSQL metadata backend")
        })
    }

    /// Used by nidx_binding to insert in seq order (we don't have NATS to keep sequence)
    pub async fn max_seq(&self) -> sqlx::Result<i64> {
        let pool = &self.pool;
        let seqs: Vec<i64> = with_db!(DB, pool, |_Db, conn| {
            sqlx::query_scalar(
                "SELECT COALESCE(MAX(seq), 1) FROM segments
                 UNION
                 SELECT COALESCE(MAX(seq), 1) FROM deletions",
            )
            .fetch_all(conn)
            .await?
        });
        Ok(*seqs.iter().max().unwrap_or(&1))
    }
}
