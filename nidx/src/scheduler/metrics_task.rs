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

use std::time::Duration;

use crate::{
    NidxMetadata,
    metadata::{Exec, IntoExec, now},
    metrics::{
        self,
        scheduler::{JobFamily, JobState},
    },
};

pub async fn update_merge_job_metric(metadb: &NidxMetadata) -> anyhow::Result<()> {
    let (queued, _recently_queued, running): (i64, i64, i64) = match metadb.pool.into_exec() {
        Exec::Pg(e) => {
            let job_states = sqlx::query!(
                r#"
        SELECT
        COUNT(*) FILTER (WHERE started_at IS NULL AND enqueued_at < NOW() - INTERVAL '1 minute') AS "queued!",
        COUNT(*) FILTER (WHERE started_at IS NULL AND enqueued_at > NOW() - INTERVAL '1 minute') AS "recently_queued!",
        COUNT(*) FILTER (WHERE started_at IS NOT NULL) AS "running!"
        FROM merge_jobs;
        "#
            )
            .fetch_one(e)
            .await?;
            (job_states.queued, job_states.recently_queued, job_states.running)
        }
        Exec::Sqlite(e) => {
            sqlx::query_as(
                "SELECT
                 COUNT(*) FILTER (WHERE started_at IS NULL AND enqueued_at < ?1),
                 COUNT(*) FILTER (WHERE started_at IS NULL AND enqueued_at > ?1),
                 COUNT(*) FILTER (WHERE started_at IS NOT NULL)
                 FROM merge_jobs",
            )
            .bind(now() - Duration::from_secs(60))
            .fetch_one(e)
            .await?
        }
    };
    metrics::scheduler::QUEUED_JOBS
        .get_or_create(&JobFamily {
            state: JobState::Queued,
        })
        .set(queued);
    metrics::scheduler::QUEUED_JOBS
        .get_or_create(&JobFamily {
            state: JobState::RecentlyQueued,
        })
        .set(queued);
    metrics::scheduler::QUEUED_JOBS
        .get_or_create(&JobFamily {
            state: JobState::Running,
        })
        .set(running);

    Ok(())
}
