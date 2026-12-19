use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::anyhow;
use nostrwire::ClientMessage;
use nostrwire::relay::{self, Received};
use searchnos::app_state::AppState;
use searchnos::client_addr::ClientAddr;
use searchnos::relay_sender::RelaySender;
use searchnos::search::handlers::{
    ClientMessageError, SubscriptionManager, handle_close, handle_req,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tracing::{Instrument, Span};

use super::http;

#[cfg(test)]
mod tests;

static NEXT_CONNECTION_ID: AtomicU64 = AtomicU64::new(1);
const READ_BUFFER_BYTES: usize = 16 * 1024;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Serve one client socket: plain HTTP requests, or a Nostr WebSocket session on `/`.
pub(super) async fn handle_socket(
    mut reader: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin + Send + 'static,
    socket_addr: SocketAddr,
    state: Arc<AppState>,
) {
    let mut connection = relay::Connection::default().with_any_path();
    let mut buffer = vec![0; READ_BUFFER_BYTES];
    let opening = http::handshake(
        &state,
        socket_addr,
        &mut reader,
        &mut writer,
        &mut connection,
        &mut buffer,
    );
    let upgrade = match timeout(HANDSHAKE_TIMEOUT, opening).await {
        Ok(Some(upgrade)) => upgrade,
        Ok(None) => return,
        Err(_) => {
            tracing::debug!(%socket_addr, "HTTP handshake timed out");
            return;
        }
    };

    let addr = upgrade.addr;
    let span = connection_span(&addr, upgrade.encoder.compresses());

    async move {
        let active_connections = state.active_connections.fetch_add(1, Ordering::SeqCst) + 1;
        tracing::info!(active_connections, "new websocket connection");
        let (sender, writer_task) = RelaySender::spawn(writer, upgrade.encoder);
        let pinger = spawn_pinger(state.clone(), sender.clone(), Span::current());
        let mut session = Session {
            state: state.clone(),
            sender,
            subscriptions: SubscriptionManager::new(),
            addr,
        };

        let read_messages = async {
            let mut open = session.receive(&mut connection, &upgrade.rest).await;
            while open {
                open = match reader.read(&mut buffer).await {
                    Ok(0) => false,
                    Ok(n) => session.receive(&mut connection, &buffer[..n]).await,
                    Err(err) => {
                        tracing::debug!(error = %err, "failed to read from client");
                        false
                    }
                };
            }
        };
        // A failed writer must also wake a session waiting for client input.
        tokio::select! {
            _ = read_messages => {}
            _ = writer_task => {}
        }

        let active_connections = state
            .active_connections
            .fetch_sub(1, Ordering::SeqCst)
            .saturating_sub(1);
        tracing::info!(active_connections, "websocket connection closed");

        session.subscriptions.close_all(session.addr.clone()).await;

        pinger.abort();
        tracing::info!(active_connections, "disconnected");
    }
    .instrument(span)
    .await;
}

fn connection_span(addr: &ClientAddr, compression_enabled: bool) -> Span {
    let conn_id = NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed);
    let socket_addr = addr.socket_addr();
    if let Some(header) = addr.forwarded_raw() {
        tracing::info_span!(
            "connection",
            conn_id = conn_id,
            remote_ip = %socket_addr.ip(),
            remote_port = socket_addr.port(),
            forwarded = header,
            compression = compression_enabled,
        )
    } else {
        tracing::info_span!(
            "connection",
            conn_id = conn_id,
            remote_ip = %socket_addr.ip(),
            remote_port = socket_addr.port(),
            compression = compression_enabled,
        )
    }
}

fn spawn_pinger(state: Arc<AppState>, sender: RelaySender, span: Span) -> JoinHandle<()> {
    tokio::spawn(
        async move {
            loop {
                tokio::time::sleep(state.ping_interval).await;
                tracing::debug!("sending ping");
                if let Err(e) = sender.ping().await {
                    tracing::warn!("error sending ping: {}", e);
                    return;
                }
            }
        }
        .instrument(span),
    )
}

/// A Nostr WebSocket session, from the upgrade until the socket closes.
struct Session {
    state: Arc<AppState>,
    sender: RelaySender,
    subscriptions: SubscriptionManager,
    addr: ClientAddr,
}

impl Session {
    /// Handle what the client sent. Returns false once the connection is over.
    async fn receive(&mut self, connection: &mut relay::Connection, mut input: &[u8]) -> bool {
        while let Some(received) = connection.receive(&mut input) {
            let result = match received {
                Received::Message { message, text } => {
                    tracing::debug!(message_bytes = text.len(), "received text message");
                    match self.process_message(message).await {
                        Ok(()) => Ok(()),
                        Err(err) => report_error(&self.sender, err).await,
                    }
                }
                Received::Invalid {
                    command,
                    reply,
                    error,
                    ..
                } => {
                    tracing::debug!(%error, "received invalid message");
                    // A rejected REQ replaces the subscription with its ID;
                    // a rejected COUNT leaves it running.
                    if let nostrwire::RelayMessage::Closed { subscription, .. } = &reply
                        && command.as_deref() == Some("REQ")
                    {
                        self.subscriptions.stop(subscription).await;
                    }
                    self.sender.relay_message(reply).await
                }
                Received::Write(bytes) => self.sender.bytes(bytes).await,
                Received::WriteAndClose(bytes) | Received::Failed { bytes, .. } => {
                    tracing::debug!("close message received");
                    let _ = self.sender.close(bytes).await;
                    return false;
                }
                _ => Ok(()),
            };
            if let Err(err) = result {
                tracing::error!("error sending message: {}", err);
                return false;
            }
        }
        true
    }

    async fn process_message(
        &mut self,
        client_message: ClientMessage,
    ) -> Result<(), ClientMessageError> {
        match client_message {
            ClientMessage::Req {
                subscription,
                filters,
            } => {
                handle_req(
                    self.state.clone(),
                    self.sender.clone(),
                    &mut self.subscriptions,
                    &subscription,
                    filters,
                )
                .await
            }
            ClientMessage::Close(subscription_id) => {
                handle_close(&mut self.subscriptions, self.addr.clone(), &subscription_id).await;
                Ok(())
            }
            ClientMessage::Event(event) => {
                let id = event.id;
                if !self.state.allow_client_events {
                    tracing::debug!(
                        id = %nostrwire::hex::encode(&id),
                        kind = event.kind,
                        pubkey = %nostrwire::hex::encode(&event.pubkey),
                        remote_ip = %self.addr.socket_addr().ip(),
                        remote_port = self.addr.socket_addr().port(),
                        "rejected EVENT message"
                    );
                    self.sender
                        .ok(id, false, "blocked: writes disabled")
                        .await?;
                } else if let Err(err) = event.verify() {
                    self.sender
                        .ok(id, false, &format!("invalid: {err}"))
                        .await?;
                } else if !self.state.authors.allows(&event) {
                    self.sender
                        .ok(id, false, "blocked: outside the relay's social graph")
                        .await?;
                } else if let Err(err) = self.state.writer.submit(event).await {
                    tracing::warn!(
                        id = %nostrwire::hex::encode(&id),
                        error = %err,
                        "failed to store client event"
                    );
                    self.sender
                        .ok(id, false, "error: failed to store event")
                        .await?;
                } else {
                    self.sender.ok(id, true, "").await?;
                }
                Ok(())
            }
            _ => Err(anyhow!("unsupported client message type").into()),
        }
    }
}

async fn report_error(sender: &RelaySender, err: ClientMessageError) -> anyhow::Result<()> {
    match err {
        ClientMessageError::Closed {
            subscription_id,
            message,
        } => {
            tracing::debug!(%subscription_id, %message, "rejected subscription");
            sender.closed(subscription_id, &message).await
        }
        ClientMessageError::Internal(err) => {
            tracing::warn!(error = %err, "error processing message");
            sender.notice(&format!("Error: {}", err)).await
        }
    }
}
