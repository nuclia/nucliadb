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

use crate::NidxMetadata;
use crate::metadata::{Exec, IntoExec};
use nidx_protos::kb_usage::{self, KbSource, Service};
use nidx_protos::prost::*;

use sqlx::types::time::PrimitiveDateTime;
use std::{cmp::max, time::SystemTime};
use uuid::Uuid;

pub trait SendReport {
    async fn send(&self, report: kb_usage::KbUsage) -> anyhow::Result<()>;
}

pub struct NatsSendReport<'a>(pub &'a async_nats::Client);

impl SendReport for NatsSendReport<'_> {
    async fn send(&self, report: kb_usage::KbUsage) -> anyhow::Result<()> {
        self.0
            .publish("kb-usage.nuclia_db", report.encode_to_vec().into())
            .await?;
        Ok(())
    }
}

/// Send storage metrics to audit, only for KB's that have been recently updated
pub async fn audit_kb_storage(
    meta: &NidxMetadata,
    nats: impl SendReport,
    last_updated: PrimitiveDateTime,
) -> anyhow::Result<Option<PrimitiveDateTime>> {
    // (kbid, fields, paragraphs, bytes, last_update)
    let updated_storage: Vec<(Uuid, i64, i64, i64, PrimitiveDateTime)> = match meta.pool.into_exec() {
        Exec::Pg(e) => sqlx::query!(
            r#"
        SELECT
            shards.kbid,
            SUM(records) FILTER (WHERE kind = 'text')::bigint AS "fields!",
            SUM(records) FILTER (WHERE kind = 'paragraph')::bigint AS "paragraphs!",
            SUM(size_bytes)::bigint AS "bytes!",
            MAX(updated_at) AS "last_update!"
        FROM segments
        JOIN indexes ON segments.index_id = indexes.id
        JOIN shards ON indexes.shard_id = shards.id
        WHERE shards.id IN (SELECT shard_id FROM indexes WHERE updated_at > $1)
        GROUP BY shards.kbid;"#,
            last_updated
        )
        .fetch_all(e)
        .await?
        .into_iter()
        .map(|r| (r.kbid, r.fields, r.paragraphs, r.bytes, r.last_update))
        .collect(),
        Exec::Sqlite(e) => {
            sqlx::query_as(
                "SELECT
                     shards.kbid,
                     CAST(COALESCE(SUM(records) FILTER (WHERE kind = 'text'), 0) AS INTEGER),
                     CAST(COALESCE(SUM(records) FILTER (WHERE kind = 'paragraph'), 0) AS INTEGER),
                     CAST(COALESCE(SUM(size_bytes), 0) AS INTEGER),
                     MAX(updated_at)
                 FROM segments
                 JOIN indexes ON segments.index_id = indexes.id
                 JOIN shards ON indexes.shard_id = shards.id
                 WHERE shards.id IN (SELECT shard_id FROM indexes WHERE updated_at > ?)
                 GROUP BY shards.kbid",
            )
            .bind(last_updated)
            .fetch_all(e)
            .await?
        }
    };

    if updated_storage.is_empty() {
        return Ok(None);
    }

    let mut latest_update = updated_storage[0].4;

    for (kbid, fields, paragraphs, bytes, last_update) in updated_storage {
        let report = kb_usage::KbUsage {
            service: Service::NucliaDb.into(),
            timestamp: Some(SystemTime::now().into()),
            account_id: None,
            kb_id: Some(kbid.into()),
            kb_source: KbSource::Hosted.into(),
            activity_log_match: None,
            storage: Some(kb_usage::Storage {
                paragraphs: Some(paragraphs as u64),
                fields: Some(fields as u64),
                resources: None,
                bytes: Some(bytes as u64),
            }),
            ..Default::default()
        };
        nats.send(report).await?;
        latest_update = max(latest_update, last_update);
    }

    Ok(Some(latest_update))
}

#[cfg(test)]
mod tests {
    use crate::{db_test, metadata::Pool};
    use macro_rules_attribute::apply;

    use std::sync::Mutex;

    use nidx_protos::kb_usage;
    use sqlx::types::time::PrimitiveDateTime;

    use crate::{
        NidxMetadata,
        metadata::{Index, IndexConfig, Segment, Shard},
        scheduler::audit_task::audit_kb_storage,
    };

    use super::SendReport;

    struct TestSendReport(Mutex<Vec<kb_usage::KbUsage>>);

    impl SendReport for &TestSendReport {
        async fn send(&self, report: kb_usage::KbUsage) -> anyhow::Result<()> {
            self.0.lock().unwrap().push(report);
            Ok(())
        }
    }

    #[apply(db_test!)]
    async fn test_audit_report(pool: Pool) -> anyhow::Result<()> {
        let meta = NidxMetadata::new_with_pool(pool).await.unwrap();

        // Create an index with some segments
        let kbid = uuid::Uuid::new_v4();
        let shard = Shard::create(&meta.pool, kbid).await?;
        let index_text = Index::create(&meta.pool, shard.id, "text", IndexConfig::new_text()).await?;
        let segment_text = Segment::create(&meta.pool, index_text.id, 1i64.into(), 12, serde_json::Value::Null).await?;
        segment_text.mark_ready(&meta.pool, 12345).await?;
        let index_para = Index::create(&meta.pool, shard.id, "para", IndexConfig::new_paragraph()).await?;
        let segment_para = Segment::create(&meta.pool, index_para.id, 1i64.into(), 99, serde_json::Value::Null).await?;
        segment_para.mark_ready(&meta.pool, 56789).await?;

        // Should send a report
        let reporter = TestSendReport(Mutex::new(Vec::new()));
        let since = PrimitiveDateTime::MIN.replace_year(2000)?;
        let since = audit_kb_storage(&meta, &reporter, since).await?.unwrap();

        let reports = reporter.0.lock().unwrap().clone();
        reporter.0.lock().unwrap().clear();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].kb_id, Some(kbid.to_string()));
        let storage = reports[0].storage.unwrap();
        assert_eq!(storage.fields, Some(12));
        assert_eq!(storage.paragraphs, Some(99));
        assert_eq!(storage.bytes, Some(12345 + 56789));

        // No changes, no report sent
        let new_date = audit_kb_storage(&meta, &reporter, since).await?;
        assert!(new_date.is_none());
        assert!(reporter.0.lock().unwrap().is_empty());

        // Update a segment, report is sent
        let segment_para = Segment::create(&meta.pool, index_para.id, 2i64.into(), 22, serde_json::Value::Null).await?;
        segment_para.mark_ready(&meta.pool, 4444).await?;
        Index::updated_many(&meta.pool, &[index_para.id]).await?;
        let since = audit_kb_storage(&meta, &reporter, since).await?.unwrap();

        let reports = reporter.0.lock().unwrap().clone();
        reporter.0.lock().unwrap().clear();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].kb_id, Some(kbid.to_string()));
        let storage = reports[0].storage.unwrap();
        assert_eq!(storage.fields, Some(12));
        assert_eq!(storage.paragraphs, Some(99 + 22));
        assert_eq!(storage.bytes, Some(12345 + 56789 + 4444));

        // No changes, no report sent
        let new_date = audit_kb_storage(&meta, &reporter, since).await?;
        assert!(new_date.is_none());
        assert!(reporter.0.lock().unwrap().is_empty());

        Ok(())
    }
}
