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

//! Distributed LPG transport. Provision a file-backed, WorkQueue stream on the
//! exact subject below, with DiscardNew, no message expiry, and one shared
//! durable pull consumer. The consumer must use DeliverAll and explicit ACKs,
//! have MaxAckPending=1 and MaxDeliver=-1 (unlimited), and filter this subject.
//! Configure NATS `max_payload` to at least 4 MiB, and leave the stream's
//! `max_msg_size` unset or at least 4 MiB, to fit the 3 MiB LPG snapshot
//! plus protobuf and NATS headers.
//! A failed projection (even a malformed event) blocks the queue rather than
//! let newer events advance the projection watermark past that event.

use std::{fmt::Debug, future::Future, time::Duration};

use anyhow::{Context as _, Result, anyhow, ensure};
use async_nats::jetstream::{
    self, AckKind, ErrorCode,
    consumer::{AckPolicy, DeliverPolicy, PullConsumer},
    context::GetStreamErrorKind,
    message::PublishMessage,
    stream::{ConsumerErrorKind, DiscardPolicy, RetentionPolicy, StorageType},
};
use futures::StreamExt;
use nidx_protos::{LpgIndexMessage, prost::*};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

/// Dedicated LPG stream; independent of the resource indexing stream.
pub(crate) const STREAM: &str = "nidx-lpg";
/// Subject carrying protobuf-encoded `LpgIndexMessage`s.
pub(crate) const SUBJECT: &str = "nidx.lpg.mutation";
/// All indexer replicas bind to the same durable.
pub(crate) const CONSUMER: &str = "nidx-lpg";

const RECONNECT_DELAY: Duration = Duration::from_secs(5);
const RETRY_DELAY: Duration = Duration::from_secs(1);

#[derive(Clone)]
pub(crate) struct LpgPublisher {
    jetstream: jetstream::Context,
}

impl LpgPublisher {
    pub(crate) fn new(client: async_nats::Client) -> Self {
        Self {
            jetstream: jetstream::new(client),
        }
    }

    /// Publish in outbox order. Advance the outbox only after a successful PubAck.
    pub(crate) async fn publish(&self, message: LpgIndexMessage) -> Result<()> {
        let id = format!("{}:{}:{}", message.tenant_id, message.shard_id, message.event_id);
        let publish = PublishMessage::build()
            .payload(message.encode_to_vec().into())
            .message_id(id)
            .expected_stream(STREAM);
        self.jetstream
            .send_publish(SUBJECT, publish)
            .await
            .context("sending LPG mutation to JetStream")?
            .await
            .context("waiting for JetStream to confirm LPG mutation")?;
        Ok(())
    }
}

async fn get_consumer(jetstream: &jetstream::Context) -> Result<Option<PullConsumer>> {
    let stream = match jetstream.get_stream(STREAM).await {
        Ok(stream) => stream,
        Err(e) if matches!(e.kind(), GetStreamErrorKind::JetStream(err) if err.error_code() == ErrorCode::STREAM_NOT_FOUND) =>
        {
            return Ok(None);
        }
        Err(e) => return Err(e).context("looking up LPG JetStream stream"),
    };
    let cfg = &stream.cached_info().config;
    ensure!(
        cfg.subjects == [SUBJECT]
            && cfg.retention == RetentionPolicy::WorkQueue
            && cfg.storage == StorageType::File
            && cfg.discard == DiscardPolicy::New
            && cfg.max_age.is_zero()
            && (cfg.max_messages_per_subject <= 0 || cfg.discard_new_per_subject)
            && !cfg.allow_message_ttl
            && !cfg.allow_rollup
            && !cfg.no_ack
            && cfg.subject_transform.is_none(),
        "Unsafe LPG JetStream stream configuration"
    );
    let consumer: PullConsumer = match jetstream.get_consumer_from_stream(CONSUMER, STREAM).await {
        Ok(consumer) => consumer,
        Err(e) if matches!(e.kind(), ConsumerErrorKind::JetStream(err) if err.error_code() == ErrorCode::CONSUMER_NOT_FOUND) =>
        {
            return Ok(None);
        }
        Err(e) => return Err(e).context("looking up LPG JetStream consumer"),
    };
    let cfg = &consumer.cached_info().config;
    ensure!(
        cfg.durable_name.as_deref() == Some(CONSUMER)
            && cfg.filter_subject == SUBJECT
            && cfg.filter_subjects.is_empty()
            && cfg.deliver_policy == DeliverPolicy::All
            && cfg.ack_policy == AckPolicy::Explicit
            && !cfg.ack_wait.is_zero()
            && cfg.max_ack_pending == 1
            && cfg.max_deliver == -1
            && cfg.backoff.is_empty()
            && !cfg.headers_only
            && !cfg.memory_storage
            && cfg.inactive_threshold.is_zero(),
        "Unsafe LPG JetStream consumer configuration"
    );
    Ok(Some(consumer))
}

pub(crate) async fn consume<F, Fut, E>(jetstream: jetstream::Context, shutdown: CancellationToken, mut apply: F)
where
    F: FnMut(LpgIndexMessage) -> Fut,
    Fut: Future<Output = Result<(), E>>,
    E: Debug,
{
    // Missing provisioning is normal in deployments that don't use LPG.
    let run = async {
        loop {
            match get_consumer(&jetstream).await {
                Ok(Some(consumer)) => {
                    info!(stream = STREAM, consumer = CONSUMER, "Listening for LPG mutations");
                    if let Err(e) = consume_messages(consumer, &mut apply).await {
                        warn!(?e, "LPG JetStream subscription interrupted");
                    }
                }
                Ok(None) => debug!(stream = STREAM, consumer = CONSUMER, "LPG JetStream not provisioned"),
                Err(e) => error!(?e, "Cannot start LPG JetStream consumer"),
            }
            tokio::time::sleep(RECONNECT_DELAY).await;
        }
    };
    tokio::select! {
        () = shutdown.cancelled() => {},
        () = run => {},
    }
}

async fn consume_messages<F, Fut, E>(consumer: PullConsumer, apply: &mut F) -> Result<()>
where
    F: FnMut(LpgIndexMessage) -> Fut,
    Fut: Future<Output = Result<(), E>>,
    E: Debug,
{
    let progress_interval = consumer.cached_info().config.ack_wait / 2;
    let mut messages = consumer.stream().max_messages_per_batch(1).messages().await?;
    while let Some(message) = messages.next().await {
        let message = message?;
        let seq = message.info().ok().map(|info| info.stream_sequence);
        let process = async {
            loop {
                match LpgIndexMessage::decode(message.payload.clone()) {
                    Ok(mutation) => {
                        let event_id = mutation.event_id;
                        match apply(mutation).await {
                            Ok(()) => break,
                            Err(e) => error!(?seq, event_id, ?e, "LPG projection failed; retrying in order"),
                        }
                    }
                    Err(e) => {
                        error!(
                            ?seq,
                            ?e,
                            "Invalid LPG payload; blocking LPG delivery until operator intervention"
                        );
                        // Do not ACK or NAK. Let the server redeliver the poison message.
                        return;
                    }
                }
                tokio::time::sleep(RETRY_DELAY).await;
            }
            if let Err(e) = message.double_ack().await {
                warn!(
                    ?seq,
                    ?e,
                    "LPG projection applied but ACK was not confirmed; may be redelivered"
                );
            }
        };
        // Keep retrying this delivery rather than NAKing or terminating it.
        // If this replica disappears, MaxAckPending=1 makes the server
        // redeliver the unacknowledged message before any later event.
        tokio::pin!(process);
        loop {
            tokio::select! {
                () = &mut process => break,
                () = tokio::time::sleep(progress_interval) => {
                    if let Err(e) = message.ack_with(AckKind::Progress).await {
                        warn!(?seq, ?e, "Failed to extend LPG delivery lease");
                    }
                }
            }
        }
    }
    Err(anyhow!("LPG JetStream subscription ended"))
}

#[cfg(test)]
mod tests {
    use std::{env, sync::Arc};

    use async_nats::jetstream::{consumer::pull, stream};
    use tokio::{sync::Notify, sync::mpsc, time::timeout};

    use super::*;

    #[tokio::test]
    #[ignore = "requires an empty JetStream broker at NIDX_TEST_NATS_URL"]
    async fn publish_confirmation_and_ordered_redelivery() -> Result<()> {
        let client = async_nats::connect(env::var("NIDX_TEST_NATS_URL")?).await?;
        let jetstream = jetstream::new(client.clone());
        let publisher = LpgPublisher::new(client);
        let event = |event_id| LpgIndexMessage {
            tenant_id: "tenant".to_string(),
            shard_id: "shard".to_string(),
            event_id,
            mutation_json: b"mutation".to_vec(),
        };
        assert!(get_consumer(&jetstream).await?.is_none());
        assert!(publisher.publish(event(1)).await.is_err());

        let mut stream = jetstream
            .create_stream(stream::Config {
                name: STREAM.to_string(),
                subjects: vec![SUBJECT.to_string()],
                retention: RetentionPolicy::WorkQueue,
                storage: StorageType::File,
                discard: DiscardPolicy::New,
                ..Default::default()
            })
            .await?;
        assert!(get_consumer(&jetstream).await?.is_none());
        stream
            .create_consumer(pull::Config {
                durable_name: Some(CONSUMER.to_string()),
                filter_subject: SUBJECT.to_string(),
                ack_policy: AckPolicy::Explicit,
                deliver_policy: DeliverPolicy::All,
                ack_wait: Duration::from_millis(500),
                max_ack_pending: 1,
                max_deliver: -1,
                ..Default::default()
            })
            .await?;
        publisher.publish(event(1)).await?;
        publisher.publish(event(1)).await?; // A lost PubAck can lead to re-publication.
        publisher.publish(event(2)).await?;
        assert_eq!(stream.info().await?.state.messages, 2);

        // A replica that disappears without committing must not unblock event 2.
        {
            let consumer = get_consumer(&jetstream).await?.unwrap();
            let mut messages = consumer.stream().max_messages_per_batch(1).messages().await?;
            let msg = timeout(Duration::from_secs(5), messages.next()).await?.unwrap()?;
            assert_eq!(LpgIndexMessage::decode(msg.payload.clone())?, event(1));
        }

        let shutdown = CancellationToken::new();
        let applied = Arc::new(Notify::new());
        let (attempts, mut observed) = mpsc::unbounded_channel();
        let (probe_tx, mut probe_rx) = mpsc::unbounded_channel();
        let worker = tokio::spawn(consume(jetstream.clone(), shutdown.clone(), {
            let applied = applied.clone();
            let mut failed = false;
            move |msg| {
                attempts.send(msg.event_id).unwrap();
                let transient_failure = !failed;
                failed = true;
                let applied = applied.clone();
                async move {
                    if transient_failure {
                        return Err("transient projection failure");
                    }
                    if msg.event_id == 1 {
                        applied.notified().await;
                    }
                    Ok(())
                }
            }
        }));
        assert_eq!(timeout(Duration::from_secs(5), observed.recv()).await?, Some(1));
        // Start another replica during the first worker's retry. It must not
        // receive a later event even while the old event is pending past AckWait.
        let mut competing = get_consumer(&jetstream)
            .await?
            .unwrap()
            .stream()
            .max_messages_per_batch(1)
            .messages()
            .await?;
        let probe = tokio::spawn(async move {
            if let Some(Ok(msg)) = competing.next().await {
                probe_tx
                    .send(LpgIndexMessage::decode(msg.payload.clone()).unwrap().event_id)
                    .unwrap();
            }
        });
        assert_eq!(timeout(Duration::from_secs(5), observed.recv()).await?, Some(1));
        assert!(timeout(Duration::from_millis(750), probe_rx.recv()).await.is_err());
        probe.abort();
        probe.await.unwrap_err();

        applied.notify_one();
        assert_eq!(timeout(Duration::from_secs(5), observed.recv()).await?, Some(2));
        timeout(Duration::from_secs(5), async {
            while stream.info().await.unwrap().state.messages != 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;
        shutdown.cancel();
        worker.await?;
        jetstream.delete_stream(STREAM).await?;
        Ok(())
    }
}
