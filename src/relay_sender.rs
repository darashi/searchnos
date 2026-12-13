use nostrwire::relay::Encoder;
use nostrwire::{RelayMessage, SubscriptionId};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tracing::Instrument;

use crate::SOCKET_WRITE_TIMEOUT;

const OUTBOX_CAPACITY: usize = 64;

enum Outgoing {
    Message(RelayMessage),
    EventJson(SubscriptionId, String),
    Ping,
    Bytes(Vec<u8>),
    Close(Vec<u8>),
}

/// Queues messages for the one task that owns the socket's write half and the
/// connection's encoder, so frames reach the socket in the order they were
/// encoded, as permessage-deflate with context takeover requires.
#[derive(Clone)]
pub struct RelaySender {
    outbox: mpsc::Sender<Outgoing>,
}

impl RelaySender {
    pub fn spawn<W>(mut writer: W, mut encoder: Encoder) -> (Self, JoinHandle<()>)
    where
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (outbox, mut inbox) = mpsc::channel(OUTBOX_CAPACITY);
        let write_frames = async move {
            while let Some(outgoing) = inbox.recv().await {
                let (bytes, close) = match outgoing {
                    Outgoing::Message(message) => (encoder.frame(&message), false),
                    Outgoing::EventJson(subscription_id, event_json) => (
                        encoder.text(&RelayMessage::event_json(&subscription_id, &event_json)),
                        false,
                    ),
                    Outgoing::Ping => match encoder.ping(&[]) {
                        Ok(bytes) => (bytes, false),
                        Err(err) => {
                            tracing::warn!("error encoding ping: {}", err);
                            return;
                        }
                    },
                    Outgoing::Bytes(bytes) => (bytes, false),
                    Outgoing::Close(bytes) => (bytes, true),
                };
                // A partial frame cannot be retried on this connection.
                match timeout(SOCKET_WRITE_TIMEOUT, writer.write_all(&bytes)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        tracing::debug!(error = %err, "failed to write to client");
                        return;
                    }
                    Err(_) => {
                        tracing::debug!("client write timed out");
                        return;
                    }
                }
                if close {
                    break;
                }
            }
            let _ = timeout(SOCKET_WRITE_TIMEOUT, writer.shutdown()).await;
        };
        let task = tokio::spawn(write_frames.in_current_span());
        (Self { outbox }, task)
    }

    async fn send(&self, outgoing: Outgoing) -> anyhow::Result<()> {
        self.outbox
            .send(outgoing)
            .await
            .map_err(|_| anyhow::anyhow!("connection closed"))
    }

    pub async fn relay_message(&self, msg: RelayMessage) -> anyhow::Result<()> {
        self.send(Outgoing::Message(msg)).await
    }

    pub async fn event_json(
        &self,
        subscription_id: &SubscriptionId,
        event_json: impl Into<String>,
    ) -> anyhow::Result<()> {
        self.send(Outgoing::EventJson(
            subscription_id.clone(),
            event_json.into(),
        ))
        .await
    }

    pub async fn ping(&self) -> anyhow::Result<()> {
        self.send(Outgoing::Ping).await
    }

    /// Write bytes the connection produced, such as a Pong.
    pub async fn bytes(&self, bytes: Vec<u8>) -> anyhow::Result<()> {
        self.send(Outgoing::Bytes(bytes)).await
    }

    /// Write the final bytes, such as a Close frame, then close the socket.
    pub async fn close(&self, bytes: Vec<u8>) -> anyhow::Result<()> {
        self.send(Outgoing::Close(bytes)).await
    }

    pub async fn notice(&self, msg: &str) -> anyhow::Result<()> {
        self.relay_message(RelayMessage::notice(msg)).await
    }

    pub async fn closed(&self, subscription_id: SubscriptionId, msg: &str) -> anyhow::Result<()> {
        self.relay_message(RelayMessage::closed(subscription_id, msg))
            .await
    }

    pub async fn eose(&self, subscription_id: SubscriptionId) -> anyhow::Result<()> {
        self.relay_message(RelayMessage::eose(subscription_id))
            .await
    }

    pub async fn ok(&self, id: [u8; 32], status: bool, message: &str) -> anyhow::Result<()> {
        self.relay_message(RelayMessage::ok(id, status, message))
            .await
    }
}
