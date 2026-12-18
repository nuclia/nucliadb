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

//! Runtime-selectable metadata database backend.
//!
//! nidx normally stores its metadata in PostgreSQL. For embedded usage (e.g: `nidx_binding`) it can
//! also use SQLite. Model functions accept anything implementing [`IntoExec`] (a `&Pool` or a
//! `&mut Tx`) and dispatch to a backend-specific query.
//!
//! SQLite notes:
//! - All write transactions are started with `BEGIN IMMEDIATE`, to avoid lock upgrade failures.
//! - Timestamps are always generated in Rust (see [`now`]) and stored as text, which sorts chronologically.
//! - UUIDs are stored as 16-byte blobs, arrays are passed as JSON (see [`json_uuids`] and [`json_ids`]).

use std::sync::atomic::{AtomicI64, Ordering};

use either::Either;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use sqlx::types::time::{OffsetDateTime, PrimitiveDateTime};
use sqlx::{Describe, Execute, Executor, PgConnection, PgPool, Postgres, Sqlite, SqliteConnection, SqlitePool};
use uuid::Uuid;

/// Executor over a PostgreSQL pool or connection
pub enum PgExec<'c> {
    Pool(&'c PgPool),
    Conn(&'c mut PgConnection),
}

/// Executor over a SQLite pool or connection. `Conn` always comes from a [`Tx`], that is,
/// it is a connection inside a write (`BEGIN IMMEDIATE`) transaction.
pub enum SqliteExec<'c> {
    Pool(&'c SqlitePool),
    Conn(&'c mut SqliteConnection),
}

macro_rules! impl_executor {
    ($name:ident, $db:ty) => {
        impl $name<'_> {
            /// Get a shorter-lived executor, so it can be used for multiple queries
            pub fn reborrow(&mut self) -> $name<'_> {
                match self {
                    Self::Pool(p) => $name::Pool(p),
                    Self::Conn(c) => $name::Conn(&mut **c),
                }
            }
        }

        impl std::fmt::Debug for $name<'_> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(stringify!($name))
            }
        }

        impl<'c> Executor<'c> for $name<'c> {
            type Database = $db;

            fn fetch_many<'e, 'q: 'e, E>(
                self,
                query: E,
            ) -> BoxStream<
                'e,
                Result<Either<<$db as sqlx::Database>::QueryResult, <$db as sqlx::Database>::Row>, sqlx::Error>,
            >
            where
                'c: 'e,
                E: 'q + Execute<'q, $db>,
            {
                match self {
                    Self::Pool(p) => p.fetch_many(query),
                    Self::Conn(c) => c.fetch_many(query),
                }
            }

            fn fetch_optional<'e, 'q: 'e, E>(
                self,
                query: E,
            ) -> BoxFuture<'e, Result<Option<<$db as sqlx::Database>::Row>, sqlx::Error>>
            where
                'c: 'e,
                E: 'q + Execute<'q, $db>,
            {
                match self {
                    Self::Pool(p) => p.fetch_optional(query),
                    Self::Conn(c) => c.fetch_optional(query),
                }
            }

            fn prepare_with<'e, 'q: 'e>(
                self,
                sql: &'q str,
                parameters: &'e [<$db as sqlx::Database>::TypeInfo],
            ) -> BoxFuture<'e, Result<<$db as sqlx::Database>::Statement<'q>, sqlx::Error>>
            where
                'c: 'e,
            {
                match self {
                    Self::Pool(p) => p.prepare_with(sql, parameters),
                    Self::Conn(c) => c.prepare_with(sql, parameters),
                }
            }

            fn describe<'e, 'q: 'e>(self, sql: &'q str) -> BoxFuture<'e, Result<Describe<$db>, sqlx::Error>>
            where
                'c: 'e,
            {
                match self {
                    Self::Pool(p) => p.describe(sql),
                    Self::Conn(c) => c.describe(sql),
                }
            }
        }
    };
}
impl_executor!(PgExec, Postgres);
impl_executor!(SqliteExec, Sqlite);

/// A backend-specific executor, obtained via [`IntoExec`]
pub enum Exec<'c> {
    Pg(PgExec<'c>),
    Sqlite(SqliteExec<'c>),
}

/// Something queries can be run on: a `&Pool` or a `&mut Tx`
pub trait IntoExec<'c> {
    fn into_exec(self) -> Exec<'c>;
}

#[derive(Clone, Debug)]
pub enum Pool {
    Pg(PgPool),
    Sqlite(SqlitePool),
}

impl From<PgPool> for Pool {
    fn from(value: PgPool) -> Self {
        Self::Pg(value)
    }
}

impl From<SqlitePool> for Pool {
    fn from(value: SqlitePool) -> Self {
        Self::Sqlite(value)
    }
}

impl Pool {
    pub async fn begin(&self) -> sqlx::Result<Tx> {
        Ok(match self {
            Self::Pg(p) => Tx::Pg(p.begin().await?),
            Self::Sqlite(p) => Tx::Sqlite(p.begin_with("BEGIN IMMEDIATE").await?),
        })
    }

    /// Checks that a connection to the database can be acquired
    pub async fn is_healthy(&self) -> bool {
        match self {
            Self::Pg(p) => p.acquire().await.is_ok(),
            Self::Sqlite(p) => p.acquire().await.is_ok(),
        }
    }

    pub fn is_sqlite(&self) -> bool {
        matches!(self, Self::Sqlite(_))
    }

    /// Returns the PostgreSQL pool, for features only available on PostgreSQL
    pub fn as_pg(&self) -> Option<&PgPool> {
        match self {
            Self::Pg(p) => Some(p),
            Self::Sqlite(_) => None,
        }
    }

    pub async fn close(&self) {
        match self {
            Self::Pg(p) => p.close().await,
            Self::Sqlite(p) => p.close().await,
        }
    }
}

impl<'c> IntoExec<'c> for &'c Pool {
    fn into_exec(self) -> Exec<'c> {
        match self {
            Pool::Pg(p) => Exec::Pg(PgExec::Pool(p)),
            Pool::Sqlite(p) => Exec::Sqlite(SqliteExec::Pool(p)),
        }
    }
}

pub enum Tx {
    Pg(sqlx::Transaction<'static, Postgres>),
    Sqlite(sqlx::Transaction<'static, Sqlite>),
}

impl Tx {
    pub async fn commit(self) -> sqlx::Result<()> {
        match self {
            Self::Pg(t) => t.commit().await,
            Self::Sqlite(t) => t.commit().await,
        }
    }

    pub async fn rollback(self) -> sqlx::Result<()> {
        match self {
            Self::Pg(t) => t.rollback().await,
            Self::Sqlite(t) => t.rollback().await,
        }
    }
}

impl<'c> IntoExec<'c> for &'c mut Tx {
    fn into_exec(self) -> Exec<'c> {
        match self {
            Tx::Pg(t) => Exec::Pg(PgExec::Conn(t)),
            Tx::Sqlite(t) => Exec::Sqlite(SqliteExec::Conn(t)),
        }
    }
}

/// A SQLite connection holding the database write lock, see [`SqliteExec::lock`]
pub enum SqliteLocked<'c> {
    Borrowed(&'c mut SqliteConnection),
    Owned(sqlx::Transaction<'static, Sqlite>),
}

impl<'c> SqliteExec<'c> {
    /// Gets a connection that holds the database write lock. If the executor is a pool, a short
    /// `BEGIN IMMEDIATE` transaction is started, which must be finished with [`SqliteLocked::commit`].
    /// This is used for writes that generate timestamps which must be ordered as the commit order
    /// (e.g: `indexes.updated_at`, used by the searcher to detect changes).
    pub async fn lock(self) -> sqlx::Result<SqliteLocked<'c>> {
        Ok(match self {
            SqliteExec::Conn(conn) => SqliteLocked::Borrowed(conn),
            SqliteExec::Pool(pool) => SqliteLocked::Owned(pool.begin_with("BEGIN IMMEDIATE").await?),
        })
    }
}

impl SqliteLocked<'_> {
    pub fn conn(&mut self) -> &mut SqliteConnection {
        match self {
            Self::Borrowed(conn) => conn,
            Self::Owned(tx) => tx,
        }
    }

    pub async fn commit(self) -> sqlx::Result<()> {
        match self {
            Self::Borrowed(_) => Ok(()),
            Self::Owned(tx) => tx.commit().await,
        }
    }
}

static LAST_TIMESTAMP_MICROS: AtomicI64 = AtomicI64::new(0);

/// Current UTC time, as stored in SQLite. Strictly monotonic within the process, with microsecond precision.
pub fn now() -> PrimitiveDateTime {
    let real = (OffsetDateTime::now_utc().unix_timestamp_nanos() / 1000) as i64;
    let mut last = LAST_TIMESTAMP_MICROS.load(Ordering::Relaxed);
    let micros = loop {
        let next = real.max(last + 1);
        match LAST_TIMESTAMP_MICROS.compare_exchange_weak(last, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break next,
            Err(current) => last = current,
        }
    };
    let ts = OffsetDateTime::from_unix_timestamp_nanos(micros as i128 * 1000).expect("valid timestamp");
    PrimitiveDateTime::new(ts.date(), ts.time())
}

/// Encodes a list of UUIDs as a JSON array of hex strings, to be used with `IN (SELECT unhex(value) FROM json_each(?))`
pub fn json_uuids<'a>(ids: impl IntoIterator<Item = &'a Uuid>) -> String {
    let ids: Vec<String> = ids.into_iter().map(|id| id.simple().to_string()).collect();
    serde_json::to_string(&ids).unwrap()
}

/// Encodes a list of integer ids as a JSON array, to be used with `IN (SELECT value FROM json_each(?))`
pub fn json_ids(ids: impl IntoIterator<Item = i64>) -> String {
    let ids: Vec<i64> = ids.into_iter().collect();
    serde_json::to_string(&ids).unwrap()
}

/// Generates a test that runs against both PostgreSQL and SQLite metadata backends.
/// The test function receives a migrated [`Pool`] as its only argument. Use with `macro_rules_attribute::apply`:
///
/// ```ignore
/// #[apply(db_test!)]
/// async fn my_test(pool: Pool) -> anyhow::Result<()> { ... }
/// ```
#[doc(hidden)]
#[macro_export]
macro_rules! db_test {
    ($(#[$m:meta])* $vis:vis async fn $name:ident($pool:ident : $pty:ty) $(-> $ret:ty)? $body:block) => {
        #[allow(non_snake_case)]
        mod $name {
            #[allow(unused_imports)]
            use super::*;

            $(#[$m])*
            async fn inner($pool: $pty) $(-> $ret)? $body

            #[sqlx::test(migrations = false)]
            async fn postgres(pool: sqlx::PgPool) $(-> $ret)? {
                let meta = $crate::NidxMetadata::new_with_pool(pool).await.expect("migrations failed");
                inner(meta.pool).await
            }

            #[sqlx::test(migrations = false)]
            async fn sqlite(pool: sqlx::SqlitePool) $(-> $ret)? {
                let meta = $crate::NidxMetadata::new_with_pool(pool).await.expect("migrations failed");
                inner(meta.pool).await
            }
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_now_is_strictly_monotonic() {
        let mut last = now();
        for _ in 0..10_000 {
            let next = now();
            assert!(next > last);
            last = next;
        }
    }
}
