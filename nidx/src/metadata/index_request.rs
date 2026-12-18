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
use std::time::Duration;

use super::db::{Exec, IntoExec, now};

pub struct IndexRequest {
    seq: i64,
}

impl IndexRequest {
    pub fn seq(&self) -> Seq {
        self.seq.into()
    }

    pub async fn create(meta: impl IntoExec<'_>) -> sqlx::Result<IndexRequest> {
        let seq = match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_scalar!("INSERT INTO index_requests DEFAULT VALUES RETURNING seq",)
                    .fetch_one(e)
                    .await?
            }
            Exec::Sqlite(e) => {
                sqlx::query_scalar("INSERT INTO index_requests (received_at) VALUES (?) RETURNING seq")
                    .bind(now())
                    .fetch_one(e)
                    .await?
            }
        };
        Ok(IndexRequest { seq })
    }

    pub async fn delete(&self, meta: impl IntoExec<'_>) -> sqlx::Result<()> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query!("DELETE FROM index_requests WHERE seq = $1", self.seq)
                    .execute(e)
                    .await?;
            }
            Exec::Sqlite(e) => {
                sqlx::query("DELETE FROM index_requests WHERE seq = ?")
                    .bind(self.seq)
                    .execute(e)
                    .await?;
            }
        };
        Ok(())
    }

    pub async fn delete_old(meta: impl IntoExec<'_>) -> sqlx::Result<()> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query!("DELETE FROM index_requests WHERE received_at < NOW() - INTERVAL '1 minute'")
                    .execute(e)
                    .await?;
            }
            Exec::Sqlite(e) => {
                sqlx::query("DELETE FROM index_requests WHERE received_at < ?")
                    .bind(now() - Duration::from_secs(60))
                    .execute(e)
                    .await?;
            }
        };
        Ok(())
    }

    pub async fn last_ack_seq(meta: impl IntoExec<'_>) -> sqlx::Result<i64> {
        match meta.into_exec() {
            Exec::Pg(e) => {
                sqlx::query_scalar!(
                    "SELECT COALESCE(MIN(seq) - 1, (SELECT last_value FROM index_requests_seq_seq)) AS \"seq!\"
             FROM index_requests WHERE received_at > NOW() - INTERVAL '1 minute'"
                )
                .fetch_one(e)
                .await
            }
            Exec::Sqlite(e) => {
                // sqlite_sequence holds the last assigned seq (missing before the first insert, like
                // a fresh PostgreSQL sequence whose last_value is 1)
                sqlx::query_scalar(
                    "SELECT COALESCE(
                         MIN(seq) - 1,
                         (SELECT seq FROM sqlite_sequence WHERE name = 'index_requests'),
                         1
                     )
                     FROM index_requests WHERE received_at > ?",
                )
                .bind(now() - Duration::from_secs(60))
                .fetch_one(e)
                .await
            }
        }
    }
}
