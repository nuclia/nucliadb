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
use std::time::Duration;

use nidx_types::Seq;
use sqlx::{
    Database, Pool, Postgres, QueryBuilder, Transaction,
    postgres::{PgConnection, types::PgInterval},
    types::time::PrimitiveDateTime,
};
use uuid::Uuid;

use super::{Deletion, Index, IndexId, IndexKind, MergeJob};
use crate::settings::MetadataSettings;

/// A random ID to identify the lock we use during PostgreSQL migrations.
const MIGRATION_LOCK_ID: i64 = 5324678839066546102;

pub fn is_sqlite_url(url: &str) -> bool {
    url.starts_with("sqlite:")
}

/// Concrete connection reference used only inside `metadata/` so generic SQL queries
/// written once with `sqlx::query` / `sqlx::QueryBuilder` monomorphize directly against
/// `Postgres` and `Sqlite` without leaking `sqlx::Type`/`Encode`/`Decode` bounds to callers.
#[doc(hidden)]
pub enum ConnRef<'a> {
    Postgres(&'a mut PgConnection),
    #[cfg(feature = "sqlite")]
    Sqlite(&'a mut sqlx::SqliteConnection),
}

macro_rules! with_db {
    ($db_ty:ty, $meta:expr, |$db:ident, $conn:ident| $body:expr) => {{
        let mut _conn_guard = $meta.acquire().await?;
        match <$db_ty as $crate::metadata::MetadataDb>::downcast_conn(&mut *_conn_guard) {
            $crate::metadata::ConnRef::Postgres($conn) => {
                type $db = sqlx::Postgres;
                $body
            }
            #[cfg(feature = "sqlite")]
            $crate::metadata::ConnRef::Sqlite($conn) => {
                type $db = sqlx::Sqlite;
                $body
            }
        }
    }};
}
pub(crate) use with_db;

fn pg_interval_to_duration(interval: PgInterval) -> Duration {
    let micros = interval.days as i64 * 24 * 3600 * 1_000_000 + interval.microseconds;
    if micros <= 0 {
        Duration::ZERO
    } else {
        Duration::from_micros(micros as u64)
    }
}

/// Monotonic microsecond-precision UTC timestamp for SQLite.
///
/// `sqlx-sqlite` encodes `PrimitiveDateTime` as `[year]-[month]-[day] [hour]:[minute]:[second].[subsecond]`
/// with trailing zeros trimmed (or `.0` when fractional seconds are zero), which preserves chronological
/// order under SQLite's lexicographical `TEXT` comparisons and round-trips losslessly.
#[cfg(feature = "sqlite")]
pub(crate) fn monotonic_now_utc() -> PrimitiveDateTime {
    use sqlx::types::time::OffsetDateTime;
    use std::sync::atomic::{AtomicI64, Ordering};

    static LAST_MICROS: AtomicI64 = AtomicI64::new(0);

    let now_micros = (OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000) as i64;
    let mut prev = LAST_MICROS.load(Ordering::Relaxed);
    let micros = loop {
        let next = if now_micros > prev { now_micros } else { prev + 1 };
        match LAST_MICROS.compare_exchange_weak(prev, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break next,
            Err(current) => prev = current,
        }
    };

    let dt = OffsetDateTime::from_unix_timestamp_nanos(i128::from(micros) * 1_000).expect("valid UTC timestamp");
    PrimitiveDateTime::new(dt.date(), dt.time())
}

/// Database dialect operations needed by `NidxMetadata<DB>`.
///
/// `NidxMetadata<DB>` uses `sqlx`'s native `Pool<DB>`, `Transaction<'_, DB>`, and `Acquire<'_, Database = DB>`.
/// Only connection setup, migrations, transaction locking, and the small set of genuinely
/// dialect-specific SQL constructs live in this trait.
pub trait MetadataDb: Database + Sized + Send + Sync + 'static {
    fn connect_pool(settings: &MetadataSettings) -> impl Future<Output = sqlx::Result<Pool<Self>>> + Send;

    fn run_migrations(pool: &Pool<Self>) -> impl Future<Output = sqlx::Result<()>> + Send;

    fn begin_write_transaction(pool: &Pool<Self>) -> impl Future<Output = sqlx::Result<Transaction<'_, Self>>> + Send;

    fn begin_read_snapshot(pool: &Pool<Self>) -> impl Future<Output = sqlx::Result<Transaction<'_, Self>>> + Send;

    fn as_pg_pool(_pool: &Pool<Self>) -> Option<&sqlx::PgPool> {
        None
    }

    #[doc(hidden)]
    fn downcast_conn(conn: &mut Self::Connection) -> ConnRef<'_>;

    fn push_now<'args>(qb: &mut QueryBuilder<'args, Self>);

    fn push_now_offset<'args>(qb: &mut QueryBuilder<'args, Self>, offset_secs: i64);

    fn push_in_i64<'args>(qb: &mut QueryBuilder<'args, Self>, values: Vec<i64>);

    fn push_in_uuids<'args>(qb: &mut QueryBuilder<'args, Self>, values: Vec<Uuid>);

    fn index_updated_many(
        conn: &mut Self::Connection,
        index_ids: &[IndexId],
    ) -> impl Future<Output = sqlx::Result<()>> + Send;

    fn indexes_for_shards_by_kind_for_update(
        conn: &mut Self::Connection,
        shard_ids: &[Uuid],
        kind: IndexKind,
    ) -> impl Future<Output = sqlx::Result<Vec<Index>>> + Send;

    fn sync_delay(
        conn: &mut Self::Connection,
        selected_shards: &[Uuid],
        last_updated_at: PrimitiveDateTime,
        failed_index_ids: &[IndexId],
    ) -> impl Future<Output = sqlx::Result<Duration>> + Send;

    fn take_merge_job(conn: &mut Self::Connection) -> impl Future<Output = sqlx::Result<Option<MergeJob>>> + Send;

    fn create_deletion(
        conn: &mut Self::Connection,
        index_id: IndexId,
        seq: Seq,
        keys: &[String],
    ) -> impl Future<Output = sqlx::Result<Deletion>> + Send;

    fn deletions_for_index_and_seq(
        conn: &mut Self::Connection,
        index_id: IndexId,
        seq: Seq,
    ) -> impl Future<Output = sqlx::Result<Vec<Deletion>>> + Send;

    fn last_ack_seq(conn: &mut Self::Connection) -> impl Future<Output = sqlx::Result<i64>> + Send;
}

impl MetadataDb for Postgres {
    async fn connect_pool(settings: &MetadataSettings) -> sqlx::Result<Pool<Self>> {
        if is_sqlite_url(&settings.database_url) {
            #[cfg(not(feature = "sqlite"))]
            return Err(sqlx::Error::Configuration(
                "SQLite metadata backend requires building nidx with the 'sqlite' feature enabled".into(),
            ));
            #[cfg(feature = "sqlite")]
            return Err(sqlx::Error::Configuration(
                "SQLite database URL cannot be opened with the PostgreSQL metadata backend".into(),
            ));
        }

        let connect_options: sqlx::postgres::PgConnectOptions = settings
            .database_url
            .parse()
            .map_err(|e| sqlx::Error::Configuration(format!("Invalid database URL: {e}").into()))?;

        let mut pool_options = sqlx::postgres::PgPoolOptions::new().acquire_timeout(Duration::from_secs(2));

        if let Some(idle_timeout_seconds) = settings.idle_timeout_seconds {
            pool_options = pool_options.idle_timeout(Duration::from_secs(idle_timeout_seconds));
        }

        if let Some(max_lifetime_seconds) = settings.max_lifetime_seconds {
            pool_options = pool_options.max_lifetime(Duration::from_secs(max_lifetime_seconds));
        }

        pool_options.connect_with(connect_options).await
    }

    async fn run_migrations(pool: &Pool<Self>) -> sqlx::Result<()> {
        // Run migrations inside a transaction that holds a global lock, avoids races
        let mut tx = pool.begin().await?;
        sqlx::query!("SELECT pg_advisory_xact_lock($1)", MIGRATION_LOCK_ID)
            .execute(&mut *tx)
            .await?;
        sqlx::migrate!("./migrations").run(pool).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn begin_write_transaction(pool: &Pool<Self>) -> sqlx::Result<Transaction<'_, Self>> {
        pool.begin().await
    }

    async fn begin_read_snapshot(pool: &Pool<Self>) -> sqlx::Result<Transaction<'_, Self>> {
        pool.begin_with("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await
    }

    fn as_pg_pool(pool: &Pool<Self>) -> Option<&sqlx::PgPool> {
        Some(pool)
    }

    fn downcast_conn(conn: &mut Self::Connection) -> ConnRef<'_> {
        ConnRef::Postgres(conn)
    }

    fn push_now<'args>(qb: &mut QueryBuilder<'args, Self>) {
        qb.push("NOW()");
    }

    fn push_now_offset<'args>(qb: &mut QueryBuilder<'args, Self>, offset_secs: i64) {
        qb.push("NOW() + make_interval(secs => ")
            .push_bind(offset_secs as f64)
            .push(")");
    }

    fn push_in_i64<'args>(qb: &mut QueryBuilder<'args, Self>, values: Vec<i64>) {
        qb.push(" = ANY(").push_bind(values).push(")");
    }

    fn push_in_uuids<'args>(qb: &mut QueryBuilder<'args, Self>, values: Vec<Uuid>) {
        qb.push(" = ANY(").push_bind(values).push(")");
    }

    async fn index_updated_many(conn: &mut Self::Connection, index_ids: &[IndexId]) -> sqlx::Result<()> {
        sqlx::query!(
            "UPDATE indexes SET updated_at = NOW() WHERE id IN (
                SELECT id FROM indexes WHERE id = ANY ($1) FOR NO KEY UPDATE SKIP LOCKED
            )",
            index_ids as &[IndexId]
        )
        .execute(conn)
        .await?;
        Ok(())
    }

    async fn indexes_for_shards_by_kind_for_update(
        conn: &mut Self::Connection,
        shard_ids: &[Uuid],
        kind: IndexKind,
    ) -> sqlx::Result<Vec<Index>> {
        sqlx::query_as::<Self, Index>(
            "SELECT indexes.id, shard_id, kind, name, configuration, updated_at, indexes.deleted_at
             FROM indexes
             JOIN shards ON indexes.shard_id = shards.id
             WHERE shard_id = ANY($1) AND indexes.kind = $2
             FOR UPDATE",
        )
        .bind(shard_ids)
        .bind(kind)
        .fetch_all(conn)
        .await
    }

    async fn sync_delay(
        conn: &mut Self::Connection,
        selected_shards: &[Uuid],
        last_updated_at: PrimitiveDateTime,
        failed_index_ids: &[IndexId],
    ) -> sqlx::Result<Duration> {
        let failed: Vec<i64> = failed_index_ids.iter().map(IndexId::sql).collect();
        let delay = sqlx::query_scalar!(
            "SELECT NOW() - MIN(updated_at) FROM indexes WHERE ((shard_id = ANY($1) AND updated_at > $2) OR id = ANY($3)) AND deleted_at IS NULL",
            selected_shards,
            last_updated_at,
            &failed
        )
        .fetch_one(conn)
        .await?;
        Ok(delay.map(pg_interval_to_duration).unwrap_or(Duration::ZERO))
    }

    async fn take_merge_job(conn: &mut Self::Connection) -> sqlx::Result<Option<MergeJob>> {
        sqlx::query_as!(
            MergeJob,
            "WITH job AS (
                 SELECT id FROM merge_jobs
                 WHERE started_at IS NULL ORDER BY priority DESC, id LIMIT 1
                 FOR UPDATE SKIP LOCKED
             )
             UPDATE merge_jobs
             SET started_at = NOW(), running_at = NOW()
             FROM job
             WHERE merge_jobs.id = job.id
             RETURNING merge_jobs.*"
        )
        .fetch_optional(conn)
        .await
    }

    async fn create_deletion(
        conn: &mut Self::Connection,
        index_id: IndexId,
        seq: Seq,
        keys: &[String],
    ) -> sqlx::Result<Deletion> {
        sqlx::query_as!(
            Deletion,
            "INSERT INTO deletions (index_id, seq, keys) VALUES ($1, $2, $3) RETURNING *",
            index_id as IndexId,
            i64::from(&seq),
            keys
        )
        .fetch_one(conn)
        .await
    }

    async fn deletions_for_index_and_seq(
        conn: &mut Self::Connection,
        index_id: IndexId,
        seq: Seq,
    ) -> sqlx::Result<Vec<Deletion>> {
        sqlx::query_as!(
            Deletion,
            "SELECT * FROM deletions WHERE index_id = $1 AND seq <= $2 ORDER BY seq ASC",
            index_id as IndexId,
            i64::from(&seq)
        )
        .fetch_all(conn)
        .await
    }

    async fn last_ack_seq(conn: &mut Self::Connection) -> sqlx::Result<i64> {
        sqlx::query_scalar!(
            "SELECT COALESCE(MIN(seq) - 1, (SELECT last_value FROM index_requests_seq_seq)) AS \"seq!\"
             FROM index_requests WHERE received_at > NOW() - INTERVAL '1 minute'"
        )
        .fetch_one(conn)
        .await
    }
}

#[cfg(feature = "sqlite")]
impl MetadataDb for sqlx::Sqlite {
    async fn connect_pool(settings: &MetadataSettings) -> sqlx::Result<Pool<Self>> {
        use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};

        let connect_options: SqliteConnectOptions = settings
            .database_url
            .parse()
            .map_err(|e| sqlx::Error::Configuration(format!("Invalid SQLite database URL: {e}").into()))?;

        let connect_options = connect_options
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(30));

        let mut pool_options = SqlitePoolOptions::new().acquire_timeout(Duration::from_secs(30));

        if settings.database_url.contains(":memory:") {
            pool_options = pool_options.min_connections(1);
        }

        if let Some(idle_timeout_seconds) = settings.idle_timeout_seconds {
            pool_options = pool_options.idle_timeout(Duration::from_secs(idle_timeout_seconds));
        }

        if let Some(max_lifetime_seconds) = settings.max_lifetime_seconds {
            pool_options = pool_options.max_lifetime(Duration::from_secs(max_lifetime_seconds));
        }

        pool_options.connect_with(connect_options).await
    }

    async fn run_migrations(pool: &Pool<Self>) -> sqlx::Result<()> {
        sqlx::migrate!("./migrations_sqlite").run(pool).await?;
        Ok(())
    }

    async fn begin_write_transaction(pool: &Pool<Self>) -> sqlx::Result<Transaction<'_, Self>> {
        pool.begin_with("BEGIN IMMEDIATE").await
    }

    async fn begin_read_snapshot(pool: &Pool<Self>) -> sqlx::Result<Transaction<'_, Self>> {
        pool.begin().await
    }

    fn downcast_conn(conn: &mut Self::Connection) -> ConnRef<'_> {
        ConnRef::Sqlite(conn)
    }

    fn push_now<'args>(qb: &mut QueryBuilder<'args, Self>) {
        qb.push_bind(monotonic_now_utc());
    }

    fn push_now_offset<'args>(qb: &mut QueryBuilder<'args, Self>, offset_secs: i64) {
        let now = monotonic_now_utc();
        let dt = if offset_secs >= 0 {
            now + Duration::from_secs(offset_secs as u64)
        } else {
            now - Duration::from_secs(offset_secs.unsigned_abs())
        };
        qb.push_bind(dt);
    }

    fn push_in_i64<'args>(qb: &mut QueryBuilder<'args, Self>, values: Vec<i64>) {
        qb.push(" IN (");
        let mut separated = qb.separated(", ");
        for value in values {
            separated.push_bind(value);
        }
        qb.push(")");
    }

    fn push_in_uuids<'args>(qb: &mut QueryBuilder<'args, Self>, values: Vec<Uuid>) {
        qb.push(" IN (");
        let mut separated = qb.separated(", ");
        for value in values {
            separated.push_bind(value);
        }
        qb.push(")");
    }

    async fn index_updated_many(conn: &mut Self::Connection, index_ids: &[IndexId]) -> sqlx::Result<()> {
        if index_ids.is_empty() {
            return Ok(());
        }
        let mut qb = QueryBuilder::<Self>::new("UPDATE indexes SET updated_at = ");
        Self::push_now(&mut qb);
        qb.push(" WHERE id");
        Self::push_in_i64(&mut qb, index_ids.iter().map(IndexId::sql).collect());
        qb.build().execute(conn).await?;
        Ok(())
    }

    async fn indexes_for_shards_by_kind_for_update(
        conn: &mut Self::Connection,
        shard_ids: &[Uuid],
        kind: IndexKind,
    ) -> sqlx::Result<Vec<Index>> {
        if shard_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut qb = QueryBuilder::<Self>::new(
            "SELECT indexes.id, shard_id, kind, name, configuration, updated_at, indexes.deleted_at
             FROM indexes
             JOIN shards ON indexes.shard_id = shards.id
             WHERE shard_id",
        );
        Self::push_in_uuids(&mut qb, shard_ids.to_vec());
        qb.push(" AND indexes.kind = ").push_bind(kind);
        qb.build_query_as::<Index>().fetch_all(conn).await
    }

    async fn sync_delay(
        conn: &mut Self::Connection,
        selected_shards: &[Uuid],
        last_updated_at: PrimitiveDateTime,
        failed_index_ids: &[IndexId],
    ) -> sqlx::Result<Duration> {
        if selected_shards.is_empty() && failed_index_ids.is_empty() {
            return Ok(Duration::ZERO);
        }

        let mut qb = QueryBuilder::<Self>::new("SELECT MIN(updated_at) FROM indexes WHERE (");
        let mut has_clause = false;
        if !selected_shards.is_empty() {
            qb.push("(shard_id");
            Self::push_in_uuids(&mut qb, selected_shards.to_vec());
            qb.push(" AND updated_at > ").push_bind(last_updated_at).push(")");
            has_clause = true;
        }
        if !failed_index_ids.is_empty() {
            if has_clause {
                qb.push(" OR ");
            }
            qb.push("id");
            Self::push_in_i64(&mut qb, failed_index_ids.iter().map(IndexId::sql).collect());
        }
        qb.push(") AND deleted_at IS NULL");

        let min_updated: Option<PrimitiveDateTime> = qb.build_query_scalar().fetch_one(conn).await?;
        let Some(min_updated) = min_updated else {
            return Ok(Duration::ZERO);
        };

        let delta = monotonic_now_utc() - min_updated;
        if delta.is_negative() {
            Ok(Duration::ZERO)
        } else {
            Ok(Duration::from_micros(delta.whole_microseconds() as u64))
        }
    }

    async fn take_merge_job(conn: &mut Self::Connection) -> sqlx::Result<Option<MergeJob>> {
        let now = monotonic_now_utc();
        sqlx::query_as::<Self, MergeJob>(
            "UPDATE merge_jobs
             SET started_at = $1, running_at = $1
             WHERE id = (
                 SELECT id FROM merge_jobs
                 WHERE started_at IS NULL
                 ORDER BY priority DESC, id
                 LIMIT 1
             )
             RETURNING id, index_id, retries, seq, enqueued_at, started_at, running_at, priority",
        )
        .bind(now)
        .fetch_optional(conn)
        .await
    }

    async fn create_deletion(
        conn: &mut Self::Connection,
        index_id: IndexId,
        seq: Seq,
        keys: &[String],
    ) -> sqlx::Result<Deletion> {
        let keys_json = sqlx::types::Json(keys.to_vec());
        let (index_id, seq, keys): (IndexId, i64, sqlx::types::Json<Vec<String>>) = sqlx::query_as(
            "INSERT INTO deletions (index_id, seq, keys) VALUES ($1, $2, $3) RETURNING index_id, seq, keys",
        )
        .bind(index_id)
        .bind(i64::from(&seq))
        .bind(keys_json)
        .fetch_one(conn)
        .await?;
        Ok(Deletion {
            index_id,
            seq: seq.into(),
            keys: keys.0,
        })
    }

    async fn deletions_for_index_and_seq(
        conn: &mut Self::Connection,
        index_id: IndexId,
        seq: Seq,
    ) -> sqlx::Result<Vec<Deletion>> {
        let rows: Vec<(IndexId, i64, sqlx::types::Json<Vec<String>>)> = sqlx::query_as(
            "SELECT index_id, seq, keys FROM deletions WHERE index_id = $1 AND seq <= $2 ORDER BY seq ASC",
        )
        .bind(index_id)
        .bind(i64::from(&seq))
        .fetch_all(conn)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(index_id, seq, keys)| Deletion {
                index_id,
                seq: seq.into(),
                keys: keys.0,
            })
            .collect())
    }

    async fn last_ack_seq(conn: &mut Self::Connection) -> sqlx::Result<i64> {
        let cutoff = monotonic_now_utc() - Duration::from_secs(60);
        sqlx::query_scalar(
            "SELECT COALESCE(
                 MIN(seq) - 1,
                 (SELECT seq FROM sqlite_sequence WHERE name = 'index_requests'),
                 1
             )
             FROM index_requests WHERE received_at > $1",
        )
        .bind(cutoff)
        .fetch_one(conn)
        .await
    }
}
