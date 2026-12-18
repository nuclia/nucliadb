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

use std::{io::Write as _, path::Path};

use anyhow::anyhow;
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt},
    net::{UnixListener, UnixStream},
};
use tracing::*;

use crate::{NidxMetadata, metrics, settings::EnvSettings, telemetry};

#[derive(Debug, Serialize, Deserialize, clap::Subcommand)]
pub enum ControlRequest {
    Alive,
    Ready,
    SetLogLevel {
        level: String,
    },
    CheckDatabase {
        #[arg(action = clap::ArgAction::Set)]
        enabled: bool,
    },
}

/// Liveness status. Only includes problems that restarting the process is expected to fix,
/// see [`ControlServer::alive`].
#[derive(Debug, Serialize, Deserialize)]
struct Alive {
    nats_connected: Option<bool>,
}

impl Alive {
    fn all_ok(&self) -> bool {
        self.nats_connected.unwrap_or(true)
    }
}

#[derive(Debug, Serialize, Deserialize)]
enum ControlResponse {
    // Generic responses
    Success,
    Failure(String),

    // Response for ControlRequest::Alive
    Alive(Alive),

    // Response for ControlRequest::Ready
    Ready {
        alive: Alive,
        /// `None` when readiness does not depend on the database, see [`ControlServer::check_database`]
        database: Option<bool>,
        searcher_sync_delay: Option<f64>,
        searcher_initally_synced: Option<bool>,
    },
}

/// Turns the response to a liveness or readiness request into the result of the probe.
/// Responses to other requests always succeed.
fn probe_result(response: &ControlResponse) -> anyhow::Result<()> {
    match response {
        ControlResponse::Alive(alive) if !alive.all_ok() => Err(anyhow!("Not alive")),
        ControlResponse::Ready {
            alive,
            database,
            searcher_initally_synced,
            ..
        } => {
            let ready = alive.all_ok() && database.unwrap_or(true) && searcher_initally_synced.unwrap_or(true);
            if ready { Ok(()) } else { Err(anyhow!("Not ready")) }
        }
        _ => Ok(()),
    }
}

impl From<anyhow::Result<()>> for ControlResponse {
    fn from(value: anyhow::Result<()>) -> Self {
        match value {
            Ok(()) => ControlResponse::Success,
            Err(e) => ControlResponse::Failure(e.to_string()),
        }
    }
}

pub struct ControlServer {
    meta: NidxMetadata,
    searcher_synced: Option<bool>,
    nats_client: Option<async_nats::Client>,
    /// Whether readiness requires a database connection. Off by default in searchers: they serve
    /// queries from their local copy of the index and keep doing so while the database is
    /// unavailable, with results that are only as fresh as their last sync.
    /// Can be changed at runtime with `nidx ctl check-database <true|false>`.
    check_database: bool,
}

impl ControlServer {
    pub fn new(meta: NidxMetadata, has_searcher: bool, nats_client: Option<async_nats::Client>) -> Self {
        Self {
            meta,
            searcher_synced: has_searcher.then_some(false),
            nats_client,
            check_database: !has_searcher,
        }
    }

    pub async fn run(&mut self, socket_path: &Path) -> anyhow::Result<()> {
        let _ = std::fs::remove_file(socket_path);
        let socket = UnixListener::bind(socket_path)?;
        loop {
            match socket.accept().await {
                Ok((stream, _addr)) => {
                    if let Err(e) = self.run_connection(stream).await {
                        warn!("Error processing control socket message: {e:?}")
                    }
                }
                Err(e) => return Err(e.into()),
            }
        }
    }

    pub async fn run_connection(&mut self, mut stream: UnixStream) -> anyhow::Result<()> {
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await?;
        let response = self.execute_command(serde_json::from_slice(&buf)?).await;
        stream.write_all(&serde_json::to_vec(&response)?).await?;
        stream.shutdown().await?;

        Ok(())
    }

    async fn execute_command(&mut self, req: ControlRequest) -> ControlResponse {
        match req {
            ControlRequest::Alive => ControlResponse::Alive(self.alive().await),
            ControlRequest::Ready => self.ready().await,
            ControlRequest::SetLogLevel { level } => telemetry::set_log_level(&level).into(),
            ControlRequest::CheckDatabase { enabled } => {
                self.check_database = enabled;
                ControlResponse::Success
            }
        }
    }

    /// Liveness: only fails for problems that restarting this process is expected to fix.
    ///
    /// The database is deliberately not checked here. It is shared by every pod, so a database
    /// outage or a saturated connection pool would fail liveness in all pods at once and restart
    /// them, which cannot fix the database and takes down searchers that could keep serving.
    /// Restarted pods also need the database to start, so they would stay down until it recovers.
    ///
    /// The NATS connection (indexer and scheduler) is checked because the NATS client has been
    /// seen to stay disconnected until the process is restarted.
    async fn alive(&self) -> Alive {
        let nats_connected = self
            .nats_client
            .as_ref()
            .map(|c| c.connection_state() == async_nats::connection::State::Connected);
        Alive { nats_connected }
    }

    /// Readiness: whether this process can do its work. Includes liveness, the initial sync for
    /// searchers and, when [`ControlServer::check_database`] is on, a database connection.
    async fn ready(&mut self) -> ControlResponse {
        let searcher_sync_delay = if let Some(synced) = self.searcher_synced {
            let delay = metrics::searcher::SYNC_DELAY.get();
            if !synced && delay < 60.0 {
                self.searcher_synced = Some(true)
            }
            Some(delay)
        } else {
            None
        };

        let database = if self.check_database {
            Some(self.meta.pool.acquire().await.is_ok())
        } else {
            None
        };

        ControlResponse::Ready {
            alive: self.alive().await,
            database,
            searcher_sync_delay,
            searcher_initally_synced: self.searcher_synced,
        }
    }
}

pub fn control_client(settings: &EnvSettings, request: ControlRequest) -> anyhow::Result<()> {
    let socket_path = settings.control_socket.as_ref().expect("Control socket not configured");

    let mut stream = std::os::unix::net::UnixStream::connect(Path::new(&socket_path))?;
    stream.write_all(&serde_json::to_vec(&request)?)?;
    stream.shutdown(std::net::Shutdown::Write)?;

    let response: ControlResponse = serde_json::from_reader(stream)?;
    println!("{response:#?}");

    probe_result(&response)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Metadata whose pool is closed, so every connection attempt fails as if the database was down
    async fn unavailable_database(pool: sqlx::PgPool) -> NidxMetadata {
        let meta = NidxMetadata::new_with_pool(pool).await.unwrap();
        meta.pool.close().await;
        meta
    }

    #[sqlx::test]
    async fn test_alive_does_not_depend_on_database(pool: sqlx::PgPool) {
        let meta = unavailable_database(pool).await;
        for has_searcher in [false, true] {
            let server = ControlServer::new(meta.clone(), has_searcher, None);
            let response = ControlResponse::Alive(server.alive().await);
            assert!(probe_result(&response).is_ok(), "has_searcher={has_searcher}");
        }
    }

    #[sqlx::test]
    async fn test_ready_with_database(pool: sqlx::PgPool) {
        let meta = NidxMetadata::new_with_pool(pool).await.unwrap();
        let mut server = ControlServer::new(meta, false, None);

        let response = server.ready().await;
        assert!(matches!(
            response,
            ControlResponse::Ready {
                database: Some(true),
                ..
            }
        ));
        assert!(probe_result(&response).is_ok());
    }

    #[sqlx::test]
    async fn test_not_ready_without_database(pool: sqlx::PgPool) {
        let meta = unavailable_database(pool).await;
        let mut server = ControlServer::new(meta, false, None);

        let response = server.ready().await;
        assert!(matches!(
            response,
            ControlResponse::Ready {
                database: Some(false),
                ..
            }
        ));
        assert!(probe_result(&response).is_err());
    }

    #[sqlx::test]
    async fn test_searcher_ready_does_not_depend_on_database(pool: sqlx::PgPool) {
        let meta = unavailable_database(pool).await;
        let mut server = ControlServer::new(meta, true, None);

        let response = server.ready().await;
        assert!(matches!(response, ControlResponse::Ready { database: None, .. }));
    }

    #[sqlx::test]
    async fn test_database_check_toggle(pool: sqlx::PgPool) {
        let meta = unavailable_database(pool).await;

        let mut server = ControlServer::new(meta.clone(), false, None);
        server
            .execute_command(ControlRequest::CheckDatabase { enabled: false })
            .await;
        assert!(probe_result(&server.ready().await).is_ok());

        let mut searcher = ControlServer::new(meta, true, None);
        searcher
            .execute_command(ControlRequest::CheckDatabase { enabled: true })
            .await;
        let response = searcher.ready().await;
        assert!(matches!(
            response,
            ControlResponse::Ready {
                database: Some(false),
                ..
            }
        ));
    }

    #[test]
    fn test_probe_result() {
        let alive = || Alive { nats_connected: None };
        let ready = |database, searcher_initally_synced| ControlResponse::Ready {
            alive: alive(),
            database,
            searcher_sync_delay: None,
            searcher_initally_synced,
        };

        assert!(probe_result(&ControlResponse::Alive(alive())).is_ok());
        assert!(
            probe_result(&ControlResponse::Alive(Alive {
                nats_connected: Some(true)
            }))
            .is_ok()
        );
        assert!(
            probe_result(&ControlResponse::Alive(Alive {
                nats_connected: Some(false)
            }))
            .is_err()
        );

        assert!(probe_result(&ready(None, None)).is_ok());
        assert!(probe_result(&ready(Some(true), Some(true))).is_ok());
        assert!(probe_result(&ready(Some(false), None)).is_err());
        assert!(probe_result(&ready(None, Some(false))).is_err());
        assert!(
            probe_result(&ControlResponse::Ready {
                alive: Alive {
                    nats_connected: Some(false)
                },
                database: None,
                searcher_sync_delay: None,
                searcher_initally_synced: None,
            })
            .is_err()
        );

        assert!(probe_result(&ControlResponse::Success).is_ok());
        assert!(probe_result(&ControlResponse::Failure("error".to_string())).is_ok());
    }
}
