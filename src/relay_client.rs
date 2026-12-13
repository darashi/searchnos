use std::collections::VecDeque;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::time::Instant;

use anyhow::{Context, anyhow};
use nostrwire::client::{self, Received};
use nostrwire::{ClientMessage, RelayMessage};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::crypto::aws_lc_rs;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};

use crate::SOCKET_WRITE_TIMEOUT;

const READ_BUFFER_BYTES: usize = 16 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// Some relays, such as nostr.wine, refuse a handshake without one.
const USER_AGENT: &str = concat!("searchnos/", env!("CARGO_PKG_VERSION"));

trait Transport: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Transport for T {}

/// The relay closed the connection or the socket failed. Reconnecting may help.
#[derive(thiserror::Error, Debug)]
#[error("relay connection lost: {0}")]
pub struct ConnectionLost(String);

impl ConnectionLost {
    pub fn new(reason: impl Into<String>) -> Self {
        Self(reason.into())
    }
}

/// A WebSocket connection to one relay, over TCP or TLS.
///
/// `send` and `recv` are cancel-safe: bytes to write wait in `outgoing` and
/// leave it only once the socket has taken them, and incoming bytes are
/// decoded without awaiting, so a timeout around either loses nothing.
pub struct RelayClient {
    url: String,
    socket: Box<dyn Transport>,
    connection: client::Connection,
    encoder: client::Encoder,
    received: VecDeque<RelayMessage>,
    outgoing: Vec<u8>,
    // Keep the deadline across cancellations of recv, including a pending TLS flush.
    write_deadline: Option<Instant>,
    closed: Option<String>,
    /// The payload and send time of the last Ping whose Pong has not arrived.
    unanswered_ping: Option<([u8; 8], Instant)>,
    pings_sent: u64,
    buffer: Vec<u8>,
}

impl RelayClient {
    /// Connect and complete the WebSocket upgrade, or fail after `CONNECT_TIMEOUT`.
    pub async fn connect(url: &str) -> anyhow::Result<Self> {
        tokio::time::timeout(CONNECT_TIMEOUT, Self::open(url))
            .await
            .map_err(|_| anyhow!("connecting to {url} timed out"))?
    }

    async fn open(url: &str) -> anyhow::Result<Self> {
        let mut seed = [0; 32];
        getrandom::fill(&mut seed).context("failed to read OS randomness")?;
        let mut connection = client::Connection::new(url, seed)
            .with_context(|| format!("invalid relay url '{url}'"))?
            .with_header("User-Agent", USER_AGENT)?;
        let (host, port) = connection
            .address()
            .with_context(|| format!("relay url '{url}' has no address"))?;
        let host = host.to_owned();
        let tcp = TcpStream::connect((host.as_str(), port))
            .await
            .with_context(|| format!("failed to connect to {url}"))?;
        let _ = tcp.set_nodelay(true);
        let mut socket: Box<dyn Transport> = if url.starts_with("wss://") {
            let name = ServerName::try_from(host.clone())
                .with_context(|| format!("invalid TLS server name in '{url}'"))?;
            Box::new(
                TlsConnector::from(tls_config())
                    .connect(name, tcp)
                    .await
                    .with_context(|| format!("TLS handshake with {url} failed"))?,
            )
        } else {
            Box::new(tcp)
        };
        socket.write_all(&connection.request()).await?;
        socket.flush().await?;

        let mut buffer = vec![0; READ_BUFFER_BYTES];
        loop {
            let n = socket.read(&mut buffer).await?;
            if n == 0 {
                return Err(anyhow!("{url} closed the connection during the handshake"));
            }
            let mut input = &buffer[..n];
            while let Some(received) = connection.receive(&mut input) {
                match received {
                    Received::Opened { encoder, .. } => {
                        let rest = input.to_vec();
                        let mut client = Self {
                            url: url.to_owned(),
                            socket,
                            connection,
                            encoder,
                            received: VecDeque::new(),
                            outgoing: Vec::new(),
                            write_deadline: None,
                            closed: None,
                            unanswered_ping: None,
                            pings_sent: 0,
                            buffer,
                        };
                        client.decode(&rest);
                        return Ok(client);
                    }
                    Received::Refused { status, .. } => {
                        return Err(anyhow!("{url} refused the upgrade with HTTP {status}"));
                    }
                    Received::Failed { error, .. } => {
                        return Err(anyhow!("WebSocket handshake with {url} failed: {error}"));
                    }
                    Received::Write(bytes) => {
                        socket.write_all(&bytes).await?;
                        socket.flush().await?;
                    }
                    _ => {}
                }
            }
        }
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    pub async fn send(&mut self, message: &ClientMessage) -> Result<(), ConnectionLost> {
        let frame = self.encoder.frame(message);
        self.outgoing.extend_from_slice(&frame);
        self.write_outgoing().await
    }

    /// Send a Ping that the relay's matching Pong answers; see `pong_deadline`.
    pub async fn ping(&mut self) -> Result<(), ConnectionLost> {
        self.pings_sent += 1;
        let payload = self.pings_sent.to_be_bytes();
        let frame = self
            .encoder
            .ping(&payload)
            .map_err(|err| ConnectionLost(err.to_string()))?;
        self.unanswered_ping = Some((payload, Instant::now()));
        self.outgoing.extend_from_slice(&frame);
        self.write_outgoing().await
    }

    /// When the Pong for the last Ping is due, if it has not arrived yet.
    /// `recv` takes in Pongs while it waits for messages.
    pub fn pong_deadline(&self, timeout: Duration) -> Option<Instant> {
        self.unanswered_ping.map(|(_, sent_at)| sent_at + timeout)
    }

    /// The next message from the relay. Malformed messages are logged and skipped.
    pub async fn recv(&mut self) -> Result<RelayMessage, ConnectionLost> {
        loop {
            self.write_outgoing().await?;
            if let Some(message) = self.received.pop_front() {
                return Ok(message);
            }
            if let Some(reason) = &self.closed {
                return Err(ConnectionLost(reason.clone()));
            }
            let n = self
                .socket
                .read(&mut self.buffer)
                .await
                .map_err(|err| ConnectionLost(err.to_string()))?;
            if n == 0 {
                return Err(ConnectionLost("end of stream".to_owned()));
            }
            let input = std::mem::take(&mut self.buffer);
            self.decode(&input[..n]);
            self.buffer = input;
        }
    }

    fn decode(&mut self, mut input: &[u8]) {
        while let Some(received) = self.connection.receive(&mut input) {
            match received {
                Received::Message { message, .. } => self.received.push_back(message),
                Received::Invalid { error, text } => {
                    tracing::debug!(relay = %self.url, %error, %text, "ignored malformed relay message");
                }
                Received::Write(bytes) => self.outgoing.extend_from_slice(&bytes),
                Received::Pong(payload) => {
                    if self
                        .unanswered_ping
                        .is_some_and(|(sent, _)| payload == sent)
                    {
                        self.unanswered_ping = None;
                    }
                }
                Received::WriteAndClose(bytes) => {
                    self.outgoing.extend_from_slice(&bytes);
                    self.closed = Some("relay closed the WebSocket".to_owned());
                }
                Received::Failed { error, bytes } => {
                    self.outgoing.extend_from_slice(&bytes);
                    self.closed = Some(error.to_string());
                }
                _ => {}
            }
        }
    }

    async fn write_outgoing(&mut self) -> Result<(), ConnectionLost> {
        if self.outgoing.is_empty() && self.write_deadline.is_none() {
            return Ok(());
        }
        let deadline = *self
            .write_deadline
            .get_or_insert_with(|| Instant::now() + SOCKET_WRITE_TIMEOUT);
        tokio::time::timeout_at(deadline, self.flush_outgoing())
            .await
            .map_err(|_| ConnectionLost::new("relay write timed out"))??;
        self.write_deadline = None;
        Ok(())
    }

    async fn flush_outgoing(&mut self) -> Result<(), ConnectionLost> {
        let lost = |err: std::io::Error| ConnectionLost(err.to_string());
        while !self.outgoing.is_empty() {
            let n = self.socket.write(&self.outgoing).await.map_err(lost)?;
            if n == 0 {
                return Err(ConnectionLost("socket accepted no bytes".to_owned()));
            }
            self.outgoing.drain(..n);
        }
        self.socket.flush().await.map_err(lost)
    }
}

fn tls_config() -> Arc<ClientConfig> {
    static CONFIG: OnceLock<Arc<ClientConfig>> = OnceLock::new();
    CONFIG
        .get_or_init(|| {
            let roots = RootCertStore {
                roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
            };
            let config =
                ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
                    .with_safe_default_protocol_versions()
                    .expect("AWS-LC supports the default TLS versions")
                    .with_root_certificates(roots)
                    .with_no_client_auth();
            Arc::new(config)
        })
        .clone()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use nostrwire::relay;
    use tokio::net::TcpListener;

    #[tokio::test(start_paused = true)]
    async fn cancelled_write_keeps_its_original_deadline() {
        let (socket, _peer) = tokio::io::duplex(1);
        let (connection, encoder) = client::Connection::upgraded([0; 32]);
        let mut client = RelayClient {
            url: "ws://localhost/".to_owned(),
            socket: Box::new(socket),
            connection,
            encoder,
            received: VecDeque::new(),
            outgoing: Vec::new(),
            write_deadline: None,
            closed: None,
            unanswered_ping: None,
            pings_sent: 0,
            buffer: vec![0; READ_BUFFER_BYTES],
        };

        let start = Instant::now();
        assert!(
            tokio::time::timeout(SOCKET_WRITE_TIMEOUT / 2, client.ping())
                .await
                .is_err()
        );
        let err = client.recv().await.unwrap_err();
        assert_eq!(err.0, "relay write timed out");
        assert_eq!(start.elapsed(), SOCKET_WRITE_TIMEOUT);
    }

    /// Reply with the supplied events even when they don't match the request.
    pub(crate) async fn fake_relay(answer_pings: bool, events: Vec<nostrwire::Event>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut connection = relay::Connection::default();
            let mut encoder = None;
            let mut buffer = vec![0; 4096];
            loop {
                let n = match socket.read(&mut buffer).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => n,
                };
                let mut input = &buffer[..n];
                while let Some(received) = connection.receive(&mut input) {
                    match received {
                        relay::Received::Opened {
                            response,
                            encoder: opened,
                            ..
                        } => {
                            encoder = Some(opened);
                            socket.write_all(&response).await.unwrap();
                        }
                        relay::Received::Message {
                            message: ClientMessage::Req { subscription, .. },
                            ..
                        } => {
                            let encoder = encoder.as_mut().unwrap();
                            let mut frames = Vec::new();
                            for event in &events {
                                frames.extend(encoder.frame(&RelayMessage::event(
                                    subscription.clone(),
                                    event.clone(),
                                )));
                            }
                            frames.extend(encoder.frame(&RelayMessage::eose(subscription.clone())));
                            frames.extend(
                                encoder.frame(&RelayMessage::closed(subscription, "test complete")),
                            );
                            socket.write_all(&frames).await.unwrap();
                        }
                        relay::Received::Write(pong) if answer_pings => {
                            socket.write_all(&pong).await.unwrap();
                        }
                        _ => {}
                    }
                }
            }
        });
        format!("ws://{addr}/")
    }

    async fn pong_deadline_after_ping(answer_pings: bool) -> Option<Instant> {
        let mut client = RelayClient::connect(&fake_relay(answer_pings, vec![]).await)
            .await
            .unwrap();
        client.ping().await.unwrap();
        assert!(client.pong_deadline(Duration::from_secs(30)).is_some());
        // No relay message arrives, so recv only takes in the Pong until the timeout.
        let _ = tokio::time::timeout(Duration::from_millis(300), client.recv()).await;
        client.pong_deadline(Duration::from_secs(30))
    }

    #[tokio::test]
    async fn pong_clears_the_deadline() {
        assert_eq!(pong_deadline_after_ping(true).await, None);
    }

    #[tokio::test]
    async fn missing_pong_keeps_the_deadline() {
        assert!(pong_deadline_after_ping(false).await.is_some());
    }
}
