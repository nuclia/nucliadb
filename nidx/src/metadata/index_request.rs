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

use nidx_types::Seq;
use sqlx::{self, Acquire, QueryBuilder};

use super::{MetadataDb, with_db};

pub struct IndexRequest {
    seq: i64,
}

impl IndexRequest {
    pub fn seq(&self) -> Seq {
        self.seq.into()
    }

    pub fn create<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<IndexRequest>> + Send + 'a {
        async move {
            let seq: i64 = with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new("INSERT INTO index_requests (received_at) VALUES (");
                Db::push_now(&mut qb);
                qb.push(") RETURNING seq");
                qb.build_query_scalar().fetch_one(conn).await?
            });
            Ok(IndexRequest { seq })
        }
    }

    pub fn delete<'a, 'c, DB: MetadataDb>(
        &'a self,
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<()>> + Send + 'a {
        async move {
            with_db!(DB, meta, |_Db, conn| {
                sqlx::query("DELETE FROM index_requests WHERE seq = $1")
                    .bind(self.seq)
                    .execute(conn)
                    .await?;
                Ok(())
            })
        }
    }

    pub fn delete_old<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<()>> + Send + 'a {
        async move {
            with_db!(DB, meta, |Db, conn| {
                let mut qb = QueryBuilder::<Db>::new("DELETE FROM index_requests WHERE received_at < ");
                Db::push_now_offset(&mut qb, -60);
                qb.build().execute(conn).await?;
                Ok(())
            })
        }
    }

    pub fn last_ack_seq<'a, 'c, DB: MetadataDb>(
        meta: impl Acquire<'c, Database = DB> + Send + 'a,
    ) -> impl Future<Output = sqlx::Result<i64>> + Send + 'a {
        async move {
            let mut conn = meta.acquire().await?;
            DB::last_ack_seq(&mut *conn).await
        }
    }
}
