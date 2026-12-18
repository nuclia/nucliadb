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

#![allow(dead_code)] // clippy doesn't check for usage in other tests modules

pub mod cluster;
pub mod services;
pub mod utils;

pub mod metadata {
    use nidx::metadata::{Exec, IntoExec};

    pub async fn count_shards<'c>(meta: impl IntoExec<'c>) -> sqlx::Result<usize> {
        let count = match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_scalar!(r#"SELECT COUNT(*) as "count!: i64" FROM shards"#)
                    .fetch_one(e)
                    .await?
            }
            #[cfg(feature = "sqlite")]
            Exec::Sqlite(e) => {
                sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM shards")
                    .fetch_one(e)
                    .await?
            }
        };
        Ok(count as usize)
    }

    pub async fn count_indexes<'c>(meta: impl IntoExec<'c>) -> sqlx::Result<usize> {
        let count = match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_scalar!(r#"SELECT COUNT(*) as "count!: i64" FROM indexes"#)
                    .fetch_one(e)
                    .await?
            }
            #[cfg(feature = "sqlite")]
            Exec::Sqlite(e) => {
                sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM indexes")
                    .fetch_one(e)
                    .await?
            }
        };
        Ok(count as usize)
    }

    pub async fn count_segments<'c>(meta: impl IntoExec<'c>) -> sqlx::Result<usize> {
        let count = match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_scalar!(r#"SELECT COUNT(*) as "count!: i64" FROM segments"#)
                    .fetch_one(e)
                    .await?
            }
            #[cfg(feature = "sqlite")]
            Exec::Sqlite(e) => {
                sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM segments")
                    .fetch_one(e)
                    .await?
            }
        };
        Ok(count as usize)
    }

    pub async fn count_merge_jobs<'c>(meta: impl IntoExec<'c>) -> sqlx::Result<usize> {
        let count = match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_scalar!(r#"SELECT COUNT(*) as "count!: i64" FROM merge_jobs"#)
                    .fetch_one(e)
                    .await?
            }
            #[cfg(feature = "sqlite")]
            Exec::Sqlite(e) => {
                sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM merge_jobs")
                    .fetch_one(e)
                    .await?
            }
        };
        Ok(count as usize)
    }

    pub async fn count_deletions<'c>(meta: impl IntoExec<'c>) -> sqlx::Result<usize> {
        let count = match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_scalar!(r#"SELECT COUNT(*) as "count!: i64" FROM deletions"#)
                    .fetch_one(e)
                    .await?
            }
            #[cfg(feature = "sqlite")]
            Exec::Sqlite(e) => {
                sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM deletions")
                    .fetch_one(e)
                    .await?
            }
        };
        Ok(count as usize)
    }
}
