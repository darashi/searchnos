use crate::progress::{Progress, Unit};
use anyhow::{Context, anyhow};
use nostrwire::relay::{self, Received, information_response, is_information_request};
use nostrwire::{ClientMessage, KindClass, Limitation, RelayInformation};
use searchnos::app_state::AppState;
use searchnos::client_addr::ClientAddr;
use searchnos::config::{
    DEFAULT_FETCH_KINDS, PublicKeyArg, parse_fetch_kinds, parse_src_relays, parse_uri,
};
use searchnos::db_adapter::{
    insert_event_json, open_db_with_compact_workers, open_db_with_snapshot_workers,
};
use searchnos::index::fetcher::spawn_fetcher;
use searchnos::index::handlers::EventWriter;
use searchnos::maintenance::{negentropy_relays, spawn_negentropy_reconciler};
use searchnos::relay_sender::RelaySender;
use searchnos::search::handlers::{
    ClientMessageError, DEFAULT_SEARCH_LIMIT, MAX_SEARCH_LIMIT, SubscriptionManager, handle_close,
    handle_req,
};
use searchnos_db::SearchnosDB;
use std::collections::HashSet;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{env, net::SocketAddr, sync::Arc};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tracing::{Instrument, Span};

static NEXT_CONNECTION_ID: AtomicU64 = AtomicU64::new(1);
const READ_BUFFER_BYTES: usize = 16 * 1024;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

async fn process_message(
    state: Arc<AppState>,
    sender: RelaySender,
    subscriptions: &mut SubscriptionManager,
    addr: ClientAddr,
    client_message: ClientMessage,
) -> Result<(), ClientMessageError> {
    match client_message {
        ClientMessage::Req {
            subscription,
            filters,
        } => handle_req(state, sender, subscriptions, &subscription, filters).await,
        ClientMessage::Close(subscription_id) => {
            handle_close(subscriptions, addr, &subscription_id).await;
            Ok(())
        }
        ClientMessage::Event(event) => {
            let id = event.id;
            if !state.allow_client_events {
                tracing::debug!(
                    id = %nostrwire::hex::encode(&id),
                    kind = event.kind,
                    pubkey = %nostrwire::hex::encode(&event.pubkey),
                    remote_ip = %addr.socket_addr().ip(),
                    remote_port = addr.socket_addr().port(),
                    "rejected EVENT message"
                );
                sender.ok(id, false, "blocked: writes disabled").await?;
            } else if let Err(err) = event.verify() {
                sender.ok(id, false, &format!("invalid: {err}")).await?;
            } else if let Err(err) = state.writer.submit(event).await {
                tracing::warn!(
                    id = %nostrwire::hex::encode(&id),
                    error = %err,
                    "failed to store client event"
                );
                sender.ok(id, false, "error: failed to store event").await?;
            } else {
                sender.ok(id, true, "").await?;
            }
            Ok(())
        }
        _ => Err(anyhow!("unsupported client message type").into()),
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
                    match process_message(
                        self.state.clone(),
                        self.sender.clone(),
                        &mut self.subscriptions,
                        self.addr.clone(),
                        message,
                    )
                    .await
                    {
                        Ok(()) => Ok(()),
                        Err(err) => report_error(&self.sender, err).await,
                    }
                }
                Received::Invalid { reply, error, .. } => {
                    tracing::debug!(%error, "received invalid message");
                    if let nostrwire::RelayMessage::Closed { subscription, .. } = &reply {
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

fn header_value<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(header, _)| header.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

fn route_path(path: &str) -> &str {
    path.split_once('?').map_or(path, |(path, _)| path)
}

struct Upgrade {
    headers: Vec<(String, String)>,
    encoder: relay::Encoder,
    /// Bytes the client sent after the upgrade request in the same read.
    rest: Vec<u8>,
}

/// Answer plain HTTP requests until the client upgrades to a WebSocket on `/`.
async fn handshake(
    state: &AppState,
    reader: &mut (impl AsyncRead + Unpin),
    writer: &mut (impl AsyncWrite + Unpin),
    connection: &mut relay::Connection,
    buffer: &mut [u8],
) -> Option<Upgrade> {
    loop {
        let n = reader.read(buffer).await.ok()?;
        if n == 0 {
            if let Some(bytes) = connection.receive_eof() {
                let _ = writer.write_all(&bytes).await;
            }
            return None;
        }
        let mut input = &buffer[..n];
        while let Some(received) = connection.receive(&mut input) {
            let (bytes, done) = match received {
                Received::Opened {
                    response,
                    headers,
                    path,
                    encoder,
                } if route_path(&path) == "/" => {
                    writer.write_all(&response).await.ok()?;
                    return Some(Upgrade {
                        headers,
                        encoder,
                        rest: input.to_vec(),
                    });
                }
                Received::Opened { .. } => (NOT_FOUND.to_vec(), true),
                Received::HttpRequest {
                    method,
                    headers,
                    path,
                    default_response,
                } => (
                    http_response(state, &method, &headers, &path, default_response).await,
                    true,
                ),
                Received::Write(bytes) => (bytes, false),
                Received::WriteAndClose(bytes) | Received::Failed { bytes, .. } => (bytes, true),
                _ => continue,
            };
            let written = writer.write_all(&bytes).await;
            if done || written.is_err() {
                let _ = writer.shutdown().await;
                return None;
            }
        }
    }
}

/// Serve one client socket: plain HTTP requests, or a Nostr WebSocket session on `/`.
async fn handle_socket(
    mut reader: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin + Send + 'static,
    socket_addr: SocketAddr,
    state: Arc<AppState>,
) {
    let mut connection = relay::Connection::default().with_any_path();
    let mut buffer = vec![0; READ_BUFFER_BYTES];
    let opening = handshake(
        &state,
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

    let forwarded_header = state
        .respect_forwarded_headers
        .then(|| header_value(&upgrade.headers, "forwarded"))
        .flatten();
    let addr = ClientAddr::from_headers(socket_addr, forwarded_header);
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

const NOT_FOUND: &[u8] =
    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

async fn http_response(
    state: &AppState,
    method: &str,
    headers: &[(String, String)],
    path: &str,
    default_response: &[u8],
) -> Vec<u8> {
    match route_path(path) {
        "/healthz" if matches!(method, "GET" | "HEAD") => {
            tracing::debug!("health check");
            let (status, body) = health_check(state).await;
            text_response(method, status, &body)
        }
        "/" if is_information_request(method, headers) => {
            information_response(method, &state.relay_info)
        }
        "/" | "/healthz" => default_response.to_vec(),
        _ => NOT_FOUND.to_vec(),
    }
}

fn text_response(method: &str, status: u16, body: &str) -> Vec<u8> {
    let reason = match status {
        200 => "OK",
        _ => "Service Unavailable",
    };
    let mut response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    if method != "HEAD" {
        response.push_str(body);
    }
    response.into_bytes()
}

const HTTP_OK: u16 = 200;
const HTTP_SERVICE_UNAVAILABLE: u16 = 503;

fn health_check_response(
    latest_event_created_at: Option<u64>,
    now: u64,
    max_event_age: Duration,
) -> (u16, String) {
    let Some(latest_event_created_at) = latest_event_created_at else {
        return (HTTP_SERVICE_UNAVAILABLE, "no events found".to_string());
    };

    let age_seconds = now.saturating_sub(latest_event_created_at);
    if age_seconds > max_event_age.as_secs() {
        (
            HTTP_SERVICE_UNAVAILABLE,
            format!(
                "latest event is stale: latest_event_age_seconds={age_seconds} max_age_seconds={}",
                max_event_age.as_secs()
            ),
        )
    } else {
        (
            HTTP_OK,
            format!("OK latest_event_age_seconds={age_seconds}"),
        )
    }
}

async fn health_check(state: &AppState) -> (u16, String) {
    let db = state.db.clone();
    let now = current_unix_timestamp();
    let latest = tokio::task::spawn_blocking(move || latest_event_created_at(&db, now))
        .await
        .unwrap_or_else(|err| Err(err.into()));
    match latest {
        Ok(latest_event_created_at) => {
            health_check_response(latest_event_created_at, now, state.health_max_event_age)
        }
        Err(err) => (
            HTTP_SERVICE_UNAVAILABLE,
            format!("health check failed: {err}"),
        ),
    }
}

fn latest_event_created_at(db: &SearchnosDB, now: u64) -> anyhow::Result<Option<u64>> {
    let filters_json = format!(r#"[{{"limit":1,"until":{now}}}]"#);
    let Some(event_json) = db
        .query(&filters_json)
        .map_err(|err| anyhow::anyhow!("failed to query latest event: {err}"))?
        .into_iter()
        .next()
    else {
        return Ok(None);
    };

    #[derive(serde::Deserialize)]
    struct Timestamp {
        created_at: u64,
    }
    let Timestamp { created_at } =
        serde_json::from_str(&event_json).context("failed to parse latest event JSON")?;

    Ok(Some(created_at))
}

fn current_unix_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

use clap::{Args as ClapArgs, Parser, Subcommand};

mod cmd;
mod progress;

#[derive(Parser, Debug)]
#[command(about,long_about = None)]
struct Cli {
    #[command(flatten)]
    common: CommonArgs,

    #[command(subcommand)]
    command: Command,
}

#[derive(ClapArgs, Debug)]
pub struct CommonArgs {
    /// Path to searchnos-db storage directory
    #[arg(long, env = "SEARCHNOS_DB_PATH", default_value = "data")]
    db_path: String,
    /// Number of worker threads used by automatic compaction
    #[arg(long, env = "SEARCHNOS_COMPACT_WORKERS")]
    compact_workers: Option<NonZeroUsize>,
}

impl CommonArgs {
    pub fn open_db(&self) -> anyhow::Result<searchnos_db::SearchnosDB> {
        open_db_with_compact_workers(&self.db_path, self.compact_workers)
    }
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Display basic database statistics
    Stat,
    /// Compact the current hot event file into per-day partitions
    Compact,
    /// Rebuild partition search and visibility sidecars
    Reindex {
        /// Rebuild sidecars even when existing sidecar files are present
        #[arg(long)]
        force: bool,
    },
    /// Export all events as newline-delimited JSON sorted by newest first
    Export,
    /// Dump stored ndb notes as length-prefixed binary records
    Dump {
        /// Path to the output dump file
        output_path: PathBuf,
    },
    /// Load stored ndb notes from length-prefixed binary dumps
    Load {
        /// Paths to the input dump files
        #[arg(value_name = "INPUT_PATH", required = true, num_args = 1..)]
        input_paths: Vec<PathBuf>,
    },
    Serve(Box<ServeArgs>),
    Import(ImportArgs),
}

#[derive(ClapArgs, Debug)]
struct ServeArgs {
    /// Port to listen on
    #[arg(long, env, default_value_t = 3000)]
    port: u16,

    /// Accept EVENT submissions from clients for testing
    #[arg(long, env = "SEARCHNOS_ALLOW_CLIENT_EVENTS")]
    allow_client_events: bool,

    /// Comma-separated list of relays to fetch events from
    #[arg(
        long = "src-relays",
        env = "SRC_RELAYS",
        value_delimiter = ',',
        num_args = 0..
    )]
    src_relays: Vec<String>,

    /// Comma-separated list of event kind numbers to fetch
    #[arg(
        long = "fetch-kinds",
        env = "FETCH_KINDS",
        value_delimiter = ',',
        num_args = 0..
    )]
    fetch_kinds: Vec<String>,

    /// Comma-separated list of relays to reconcile with negentropy on SIGUSR2
    #[arg(
        long = "negentropy-relays",
        env = "NEGENTROPY_RELAYS",
        value_delimiter = ',',
        num_args = 0..
    )]
    negentropy_relays: Vec<String>,

    /// Number of recent UTC days to reconcile with negentropy
    #[arg(long = "negentropy-days", env = "NEGENTROPY_DAYS", default_value_t = 2)]
    negentropy_days: u64,

    /// Interval in seconds between periodic negentropy reconciles (disabled when unset).
    /// The first run happens one interval after startup.
    #[arg(
        long = "negentropy-interval-seconds",
        env = "NEGENTROPY_INTERVAL_SECONDS"
    )]
    negentropy_interval_seconds: Option<NonZeroU64>,

    /// Maximum number of subscriptions per client
    #[arg(long, env, default_value_t = 20)]
    max_subscriptions: usize,

    /// Maximum number of filters per subscription
    #[arg(long, env, default_value_t = 8)]
    max_filters: usize,

    /// Maximum number of recent UTC day partitions searched
    #[arg(long = "search-days", env = "SEARCH_DAYS")]
    search_days: Option<NonZeroU64>,

    /// Number of concurrent initial search worker threads across all clients
    #[arg(long, env, default_value_t = NonZeroUsize::new(8).unwrap())]
    max_search_threads: NonZeroUsize,

    /// Ping interval in seconds
    #[arg(long, env, default_value_t = 55)]
    ping_interval: u64,

    /// Maximum allowed age in seconds for the newest stored event
    #[arg(
        long = "health-max-event-age-seconds",
        env = "HEALTH_MAX_EVENT_AGE_SECONDS",
        default_value_t = 300
    )]
    health_max_event_age_seconds: u64,

    /// Use Forwarded header when logging client addresses
    #[arg(long = "respect-forwarded", env = "SEARCHNOS_RESPECT_FORWARDED")]
    respect_forwarded_headers: bool,

    /// Relay name returned in NIP-11 metadata
    #[arg(long = "relay-name", env = "RELAY_NAME", default_value = "searchnos")]
    relay_name: String,

    /// Relay description returned in NIP-11 metadata
    #[arg(
        long = "relay-description",
        env = "RELAY_DESCRIPTION",
        default_value = "searchnos relay"
    )]
    relay_description: String,

    /// Public key of the relay administrator
    #[arg(long, env)]
    relay_pubkey: Option<PublicKeyArg>,

    /// Relay's own public key
    #[arg(long, env)]
    relay_self: Option<PublicKeyArg>,

    /// Administrator contact URI, for example mailto:admin@example.org
    #[arg(long, env, value_parser = parse_uri)]
    relay_contact: Option<String>,

    /// URL of the relay icon
    #[arg(long, env, value_parser = parse_uri)]
    relay_icon: Option<String>,

    /// URL of the relay banner
    #[arg(long, env, value_parser = parse_uri)]
    relay_banner: Option<String>,

    /// URL of the relay terms of service
    #[arg(long, env, value_parser = parse_uri)]
    relay_terms_of_service: Option<String>,
}

impl ServeArgs {
    fn relay_information(&self, version: &str) -> RelayInformation {
        RelayInformation {
            name: Some(self.relay_name.clone()),
            description: Some(self.relay_description.clone()),
            pubkey: self.relay_pubkey.map(PublicKeyArg::into_bytes),
            self_pubkey: self.relay_self.map(PublicKeyArg::into_bytes),
            contact: self.relay_contact.clone(),
            icon: self.relay_icon.clone(),
            banner: self.relay_banner.clone(),
            terms_of_service: self.relay_terms_of_service.clone(),
            supported_nips: [1, 9, 11, 22, 28, 40, 50].into(),
            software: Some(env!("CARGO_PKG_REPOSITORY").to_owned()),
            version: Some(version.to_owned()),
            limitation: Limitation {
                max_subscriptions: Some(self.max_subscriptions as u64),
                default_limit: Some(DEFAULT_SEARCH_LIMIT),
                max_limit: Some(MAX_SEARCH_LIMIT),
                ..Limitation::default()
            },
            ..RelayInformation::default()
        }
    }
}

#[derive(ClapArgs, Debug)]
struct ImportArgs {
    /// Path to JSONL file containing events
    #[arg(value_name = "JSONL_PATH")]
    import_path: String,

    /// Comma-separated list of event kind numbers to import
    #[arg(
        long = "fetch-kinds",
        env = "FETCH_KINDS",
        value_delimiter = ',',
        num_args = 0..
    )]
    fetch_kinds: Vec<String>,
}

async fn app(common: &CommonArgs, args: &ServeArgs) -> anyhow::Result<Arc<AppState>> {
    let version = format!(
        "v{}-{}",
        env!("CARGO_PKG_VERSION"),
        env!("GIT_HASH").chars().take(7).collect::<String>()
    );
    tracing::info!("{} {}", env!("CARGO_PKG_NAME"), version);

    let src_relays = parse_src_relays(&args.src_relays)?;
    let negentropy_relays = negentropy_relays(args.negentropy_relays.clone());
    let mut fetch_kinds = parse_fetch_kinds(&args.fetch_kinds)?;
    if fetch_kinds.is_empty() && (!src_relays.is_empty() || !negentropy_relays.is_empty()) {
        fetch_kinds = DEFAULT_FETCH_KINDS.to_vec();
    }
    if !fetch_kinds.is_empty() {
        fetch_kinds.sort();
        fetch_kinds.dedup();
    }

    tracing::info!(
        path = %common.db_path,
        "opening searchnos-db"
    );

    let db = Arc::new(open_db_with_snapshot_workers(
        &common.db_path,
        common.compact_workers,
        args.max_search_threads,
    )?);
    spawn_background_reindex(db.clone());

    let writer = EventWriter::spawn(db.clone())?;
    let app_state = Arc::new(AppState {
        db,
        writer,
        allow_client_events: args.allow_client_events,
        relay_info: args.relay_information(&version),
        max_subscriptions: args.max_subscriptions,
        max_filters: args.max_filters,
        search_days: args.search_days,
        ping_interval: Duration::from_secs(args.ping_interval),
        respect_forwarded_headers: args.respect_forwarded_headers,
        active_connections: AtomicUsize::new(0),
        health_max_event_age: Duration::from_secs(args.health_max_event_age_seconds),
    });

    if let Some(search_days) = args.search_days {
        tracing::info!(
            days = search_days.get(),
            "configured search partition limit"
        );
    }

    tracing::info!(
        threads = args.max_search_threads.get(),
        "configured subscription snapshot workers"
    );

    if !src_relays.is_empty() {
        tracing::info!(relays = ?src_relays, kinds = ?fetch_kinds, "configured source fetching");
        spawn_fetcher(&app_state.writer, src_relays, fetch_kinds.clone());
    }

    if !negentropy_relays.is_empty() {
        tracing::info!(
            relays = ?negentropy_relays,
            kinds = ?fetch_kinds,
            days = args.negentropy_days,
            interval_seconds = ?args.negentropy_interval_seconds,
            "configured negentropy reconcile"
        );
    }
    spawn_negentropy_reconciler(
        app_state.db.clone(),
        negentropy_relays,
        args.negentropy_days,
        args.negentropy_interval_seconds
            .map(|seconds| Duration::from_secs(seconds.get())),
        fetch_kinds,
    );

    Ok(app_state)
}

/// Rebuild missing or stale search sidecars while serving. Queries keep
/// searching a stale sidecar until its partition is rebuilt.
fn spawn_background_reindex(db: Arc<SearchnosDB>) {
    let spawned = std::thread::Builder::new()
        .name("searchnos-reindex".to_owned())
        .spawn(move || match db.reindex() {
            Ok(stats) => tracing::info!(
                files = stats.files,
                skipped_files = stats.skipped_files,
                events = stats.events,
                "finished background reindex"
            ),
            Err(err) => tracing::warn!(error = %err, "background reindex failed"),
        });
    if let Err(err) = spawned {
        tracing::warn!(error = %err, "failed to start background reindex");
    }
}

async fn serve(listener: TcpListener, state: Arc<AppState>) -> anyhow::Result<()> {
    loop {
        match listener.accept().await {
            Ok((stream, socket_addr)) => {
                let _ = stream.set_nodelay(true);
                let (reader, writer) = stream.into_split();
                tokio::spawn(handle_socket(reader, writer, socket_addr, state.clone()));
            }
            Err(err) => {
                tracing::warn!(error = %err, "failed to accept connection");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

fn init_tracing() {
    let _ = tracing_log::LogTracer::init();
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .without_time()
        .try_init();
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();
    let Cli { common, command } = Cli::parse();
    match command {
        Command::Stat => cmd::stat::run(common).await,
        Command::Compact => cmd::compact::run(common).await,
        Command::Reindex { force } => cmd::reindex::run(common, force).await,
        Command::Export => cmd::export::run(common).await,
        Command::Dump { output_path } => cmd::dump::run(common, output_path).await,
        Command::Load { input_paths } => cmd::load::run(common, input_paths).await,
        Command::Serve(args) => run_serve(common, *args).await,
        Command::Import(args) => run_import(common, args).await,
    }
}

async fn run_serve(common: CommonArgs, args: ServeArgs) -> anyhow::Result<()> {
    let state = app(&common, &args).await?;

    let addr = SocketAddr::from(([0, 0, 0, 0], args.port));
    tracing::info!("listening on {}", addr);
    let listener = TcpListener::bind(addr).await?;
    serve(listener, state).await
}

#[derive(Debug)]
struct ImportSummary {
    inserted: usize,
    skipped_kind: usize,
}

async fn run_import(common: CommonArgs, args: ImportArgs) -> anyhow::Result<()> {
    let summary = tokio::task::spawn_blocking(move || import_blocking(common, args)).await??;
    tracing::info!(
        inserted = summary.inserted,
        skipped_kind = summary.skipped_kind,
        "import completed"
    );
    Ok(())
}

fn import_blocking(common: CommonArgs, args: ImportArgs) -> Result<ImportSummary, anyhow::Error> {
    let fetch_kinds = parse_fetch_kinds(&args.fetch_kinds)?;
    let allowed_kinds: Option<HashSet<u16>> = if fetch_kinds.is_empty() {
        None
    } else {
        Some(fetch_kinds.into_iter().collect())
    };

    let file = File::open(&args.import_path)
        .with_context(|| format!("failed to open {}", args.import_path))?;
    let total_bytes = file.metadata()?.len();
    let mut reader = BufReader::new(file);
    let db = common.open_db()?;
    let mut progress = Progress::new(Unit::Bytes);

    let mut inserted = 0usize;
    let mut skipped_kind = 0usize;
    let mut bytes_read = 0u64;
    let mut line = String::new();
    for line_number in 1usize.. {
        line.clear();
        let n = reader
            .read_line(&mut line)
            .with_context(|| format!("failed to read line {line_number}"))?;
        if n == 0 {
            break;
        }
        bytes_read += n as u64;
        progress.update(bytes_read, Some(total_bytes));
        let raw_line = line.trim_end_matches(['\r', '\n']);
        if raw_line.trim().is_empty() {
            continue;
        }

        #[derive(serde::Deserialize)]
        struct EventKind {
            kind: u16,
        }
        let event: EventKind = serde_json::from_str(raw_line)
            .with_context(|| format!("failed to parse event at line {line_number}"))?;
        if KindClass::of(event.kind) == KindClass::Ephemeral
            || allowed_kinds
                .as_ref()
                .is_some_and(|kinds| !kinds.contains(&event.kind))
        {
            skipped_kind += 1;
        } else {
            insert_event_json(&db, raw_line)
                .with_context(|| format!("failed to import event at line {line_number}"))?;
            inserted += 1;
        }
    }

    if inserted + skipped_kind > 0 {
        progress.finish(format_args!(
            "Imported {inserted} events (skipped {skipped_kind}) into {}",
            common.db_path
        ));
    }

    Ok(ImportSummary {
        inserted,
        skipped_kind,
    })
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};

    use nostr_sdk::prelude::{FinalizeEvent, Kind};

    use super::*;

    // Each test database maps 10 TiB of virtual address space for its visibility index.
    static SERVER_TEST_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

    fn find_available_port() -> std::io::Result<u16> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let port = listener.local_addr()?.port();
        Ok(port)
    }

    fn default_serve_args(port: u16) -> ServeArgs {
        ServeArgs {
            port,
            allow_client_events: false,
            src_relays: Vec::new(),
            fetch_kinds: Vec::new(),
            negentropy_relays: Vec::new(),
            negentropy_days: 2,
            negentropy_interval_seconds: None,
            max_subscriptions: 100,
            max_filters: 32,
            search_days: None,
            max_search_threads: NonZeroUsize::new(8).unwrap(),
            ping_interval: 55,
            health_max_event_age_seconds: 300,
            respect_forwarded_headers: false,
            relay_name: "searchnos".to_string(),
            relay_description: "searchnos relay".to_string(),
            relay_pubkey: None,
            relay_self: None,
            relay_contact: None,
            relay_icon: None,
            relay_banner: None,
            relay_terms_of_service: None,
        }
    }

    async fn test_socket() -> (
        CommonArgs,
        Arc<AppState>,
        tokio::io::DuplexStream,
        JoinHandle<()>,
    ) {
        let common = CommonArgs {
            db_path: std::env::temp_dir()
                .join(format!("searchnos-socket-{}", getrandom::u64().unwrap()))
                .display()
                .to_string(),
            compact_workers: None,
        };
        let state = app(&common, &default_serve_args(0)).await.unwrap();
        let (client, server) = tokio::io::duplex(64);
        let (reader, writer) = tokio::io::split(server);
        let addr = "127.0.0.1:1".parse().unwrap();
        let task = tokio::spawn(handle_socket(reader, writer, addr, state.clone()));
        (common, state, client, task)
    }

    #[tokio::test(start_paused = true)]
    async fn partial_headers_do_not_extend_the_handshake_deadline() {
        let _slot = SERVER_TEST_SLOTS.acquire().await.unwrap();
        let (common, state, mut client, task) = test_socket().await;
        client.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();
        tokio::task::yield_now().await;
        tokio::time::advance(HANDSHAKE_TIMEOUT / 2).await;
        client.write_all(b"Host: localhost\r\n").await.unwrap();
        timeout(HANDSHAKE_TIMEOUT / 2 + Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(client.read(&mut [0; 1]).await.unwrap(), 0);
        assert_eq!(state.active_connections.load(Ordering::SeqCst), 0);
        std::fs::remove_dir_all(common.db_path).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_writer_releases_connection_and_subscriptions() {
        let _slot = SERVER_TEST_SLOTS.acquire().await.unwrap();
        use nostrwire::client::{Connection, Received};

        let (common, state, mut client, task) = test_socket().await;
        let mut connection = Connection::new("ws://localhost/", [0; 32]).unwrap();
        client.write_all(&connection.request()).await.unwrap();
        let mut encoder = loop {
            let mut buf = [0; 128];
            let n = client.read(&mut buf).await.unwrap();
            assert!(n > 0);
            if let Some(Received::Opened { encoder, .. }) = connection.receive(&mut &buf[..n]) {
                break encoder;
            }
        };
        client
            .write_all(&encoder.text(r#"["REQ","live",{"search":"test"}]"#))
            .await
            .unwrap();
        // The Pong cannot fit into the 64-byte socket while the client stops reading.
        client
            .write_all(&encoder.ping(&[0; 100]).unwrap())
            .await
            .unwrap();
        tokio::task::yield_now().await;
        assert_eq!(state.active_connections.load(Ordering::SeqCst), 1);
        assert_eq!(state.writer.ephemeral_events.receiver_count(), 1);
        let start = tokio::time::Instant::now();
        timeout(Duration::from_secs(31), task)
            .await
            .unwrap()
            .unwrap();
        assert!(start.elapsed() >= Duration::from_secs(30));
        assert_eq!(state.active_connections.load(Ordering::SeqCst), 0);
        assert_eq!(state.writer.ephemeral_events.receiver_count(), 0);
        std::fs::remove_dir_all(common.db_path).unwrap();
    }

    #[test]
    fn serve_defaults_max_search_threads() {
        let cli = Cli::try_parse_from(["searchnos", "serve"]).unwrap();
        let Command::Serve(args) = cli.command else {
            panic!("expected serve command");
        };

        assert_eq!(args.max_search_threads.get(), 8);
    }

    #[test]
    fn serve_rejects_zero_max_search_threads() {
        let result = Cli::try_parse_from(["searchnos", "serve", "--max-search-threads", "0"]);

        assert!(result.is_err());
    }

    #[test]
    fn relay_information_uses_configured_metadata() {
        use nostr_sdk::prelude::{Keys, ToBech32};

        let admin = Keys::generate().public_key();
        let relay = Keys::generate().public_key();
        let cli = Cli::try_parse_from([
            "searchnos",
            "serve",
            "--relay-name",
            "Search Relay",
            "--relay-description",
            "Search public notes",
            "--relay-pubkey",
            &admin.to_bech32().unwrap(),
            "--relay-self",
            &relay.to_hex(),
            "--relay-contact",
            "mailto:admin@example.org",
            "--relay-icon",
            "https://example.org/icon.png",
            "--relay-banner",
            "https://example.org/banner.png",
            "--relay-terms-of-service",
            "https://example.org/terms",
            "--max-subscriptions",
            "7",
        ])
        .unwrap();
        let Command::Serve(args) = cli.command else {
            panic!("expected serve command");
        };
        let info: serde_json::Value =
            serde_json::from_str(&args.relay_information("test").to_json()).unwrap();
        assert_eq!(info["name"], "Search Relay");
        assert_eq!(info["description"], "Search public notes");
        assert_eq!(info["pubkey"], admin.to_hex());
        assert_eq!(info["self"], relay.to_hex());
        assert_eq!(info["contact"], "mailto:admin@example.org");
        assert_eq!(info["icon"], "https://example.org/icon.png");
        assert_eq!(info["banner"], "https://example.org/banner.png");
        assert_eq!(info["terms_of_service"], "https://example.org/terms");
        assert_eq!(info["limitation"]["max_subscriptions"], 7);
    }

    fn read_http_response(
        port: u16,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
    ) -> std::io::Result<String> {
        let mut stream = loop {
            match TcpStream::connect(("127.0.0.1", port)) {
                Ok(stream) => break stream,
                Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => {
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                Err(err) => return Err(err),
            }
        };
        write!(
            stream,
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n"
        )?;
        for (name, value) in headers {
            write!(stream, "{name}: {value}\r\n")?;
        }
        stream.write_all(b"\r\n")?;

        let mut response = String::new();
        stream.read_to_string(&mut response)?;
        Ok(response)
    }

    fn check_relay_information(port: u16) {
        let origin = ("Origin", "https://example.org");
        let get = read_http_response(
            port,
            "GET",
            "/",
            &[origin, ("Accept", "application/nostr+json")],
        )
        .unwrap();
        let options = read_http_response(
            port,
            "OPTIONS",
            "/",
            &[
                origin,
                ("Access-Control-Request-Method", "GET"),
                ("Access-Control-Request-Headers", "Accept"),
            ],
        )
        .unwrap();
        let (headers, body) = get.split_once("\r\n\r\n").unwrap();
        let (preflight_headers, preflight_body) = options.split_once("\r\n\r\n").unwrap();
        assert!(headers.starts_with("HTTP/1.1 200 OK"));
        assert!(preflight_headers.starts_with("HTTP/1.1 204 No Content"));
        assert!(preflight_body.is_empty());
        for response in [headers, preflight_headers] {
            for expected in [
                "Access-Control-Allow-Origin: *",
                "Access-Control-Allow-Methods: GET, HEAD, OPTIONS",
                "Access-Control-Allow-Headers: *",
            ] {
                assert!(
                    response
                        .lines()
                        .any(|line| line.eq_ignore_ascii_case(expected)),
                    "missing {expected}"
                );
            }
        }
        let info: serde_json::Map<String, serde_json::Value> = serde_json::from_str(body).unwrap();
        assert_eq!(info["name"], "searchnos");
        assert_eq!(info["software"], env!("CARGO_PKG_REPOSITORY"));
        assert!(env!("CARGO_PKG_REPOSITORY").starts_with("https://"));
        assert!(info.values().all(|value| !value.is_null()));
        for field in [
            "pubkey",
            "self",
            "contact",
            "icon",
            "banner",
            "terms_of_service",
        ] {
            assert!(!info.contains_key(field), "unexpected field: {field}");
        }
        assert_eq!(info["limitation"]["default_limit"], DEFAULT_SEARCH_LIMIT);
        assert_eq!(info["limitation"]["max_limit"], MAX_SEARCH_LIMIT);
    }

    #[test]
    fn health_check_reports_latest_event_age() {
        assert_eq!(
            health_check_response(None, 100, Duration::from_secs(60)),
            (HTTP_SERVICE_UNAVAILABLE, "no events found".to_string())
        );
        assert_eq!(
            health_check_response(Some(40), 100, Duration::from_secs(60)),
            (HTTP_OK, "OK latest_event_age_seconds=60".to_string())
        );
        assert_eq!(
            health_check_response(Some(39), 100, Duration::from_secs(60)),
            (
                HTTP_SERVICE_UNAVAILABLE,
                "latest event is stale: latest_event_age_seconds=61 max_age_seconds=60".to_string()
            )
        );
    }

    #[test]
    fn latest_event_created_at_ignores_future_events() {
        let temp_dir = std::env::temp_dir().join(format!(
            "searchnos-health-future-test-{}",
            getrandom::u64().unwrap()
        ));
        let db_path = temp_dir.display().to_string();
        let db = searchnos::db_adapter::open_db(&db_path).unwrap();
        let keys = nostr_sdk::prelude::Keys::generate();
        let current_event = nostr_sdk::prelude::EventBuilder::new(Kind::TextNote, "current")
            .custom_created_at(nostr_sdk::prelude::Timestamp::from_secs(100))
            .finalize(&keys)
            .unwrap();
        let future_event = nostr_sdk::prelude::EventBuilder::new(Kind::TextNote, "future")
            .custom_created_at(nostr_sdk::prelude::Timestamp::from_secs(101))
            .finalize(&keys)
            .unwrap();

        insert_event_json(&db, &current_event.as_json()).unwrap();
        insert_event_json(&db, &future_event.as_json()).unwrap();

        assert_eq!(latest_event_created_at(&db, 100).unwrap(), Some(100));

        drop(db);
        std::fs::remove_dir_all(temp_dir).unwrap();
    }

    #[tokio::test]
    async fn smoke_test() {
        let _slot = SERVER_TEST_SLOTS.acquire().await.unwrap();
        init_tracing();

        let port = match find_available_port() {
            Ok(port) => port,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
                println!("skipping smoke_test: {err}");
                return;
            }
            Err(err) => panic!("failed to find available port: {err}"),
        };
        let db_path = std::env::temp_dir()
            .join(format!("searchnos-db-test-{}", port))
            .display()
            .to_string();
        let common = CommonArgs {
            db_path: db_path.clone(),
            compact_workers: None,
        };
        let args = default_serve_args(port);
        let app = app(&common, &args).await.unwrap();
        let addr = SocketAddr::from(([127, 0, 0, 1], args.port));

        let join_handle = tokio::spawn(async move {
            let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
            serve(listener, app).await.unwrap();
        });

        tokio::task::spawn_blocking(move || check_relay_information(port))
            .await
            .unwrap();

        let client = nostr_sdk::prelude::Client::new();
        client
            .add_relay(format!("ws://localhost:{}", args.port))
            .await
            .unwrap();
        client.connect().await;

        let filter = nostr_sdk::prelude::Filter::new().search("nostr").limit(0);
        let res = client
            .fetch_events(filter)
            .timeout(Duration::from_secs(5))
            .await;
        assert!(res.is_ok());

        join_handle.abort();
    }

    #[tokio::test]
    async fn health_check_endpoint_returns_ok() {
        let _slot = SERVER_TEST_SLOTS.acquire().await.unwrap();
        init_tracing();

        let port = match find_available_port() {
            Ok(port) => port,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
                println!("skipping health_check_endpoint_returns_ok: {err}");
                return;
            }
            Err(err) => panic!("failed to find available port: {err}"),
        };
        let db_path = std::env::temp_dir()
            .join(format!("searchnos-db-health-test-{}", port))
            .display()
            .to_string();
        let common = CommonArgs {
            db_path: db_path.clone(),
            compact_workers: None,
        };
        let keys = nostr_sdk::prelude::Keys::generate();
        let event = nostr_sdk::prelude::EventBuilder::new(Kind::TextNote, "fresh event")
            .custom_created_at(nostr_sdk::prelude::Timestamp::from_secs(
                current_unix_timestamp(),
            ))
            .finalize(&keys)
            .unwrap();
        {
            let db = common.open_db().unwrap();
            insert_event_json(&db, &event.as_json()).unwrap();
        }
        let args = default_serve_args(port);
        let app = app(&common, &args).await.unwrap();
        let addr = SocketAddr::from(([127, 0, 0, 1], args.port));

        let join_handle = tokio::spawn(async move {
            let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
            serve(listener, app).await.unwrap();
        });

        let response =
            tokio::task::spawn_blocking(move || read_http_response(port, "GET", "/healthz", &[]))
                .await
                .unwrap()
                .unwrap();

        assert!(response.starts_with("HTTP/1.1 200 OK"));
        assert!(response.contains("OK latest_event_age_seconds="));

        let head =
            tokio::task::spawn_blocking(move || read_http_response(port, "HEAD", "/healthz", &[]))
                .await
                .unwrap()
                .unwrap();
        assert!(head.starts_with("HTTP/1.1 200 OK"));
        assert!(head.ends_with("\r\n\r\n"));

        join_handle.abort();
    }

    // Exercise the WebSocket parser and the subscription limit without a TCP listener.
    async fn check_subscription_replies(requests: &[(&str, &str, usize)]) {
        let _slot = SERVER_TEST_SLOTS.acquire().await.unwrap();
        let common = CommonArgs {
            db_path: std::env::temp_dir()
                .join(format!(
                    "searchnos-subscriptions-{}",
                    getrandom::u64().unwrap()
                ))
                .display()
                .to_string(),
            compact_workers: None,
        };
        let mut args = default_serve_args(0);
        args.max_subscriptions = 1;
        args.max_filters = 2;
        let (mut relay, encoder) = relay::Connection::upgraded();
        let (mut client, mut client_encoder) = nostrwire::client::Connection::upgraded([0; 32]);
        let (mut reader, writer) = tokio::io::duplex(4096);
        let (sender, _writer) = RelaySender::spawn(writer, encoder);
        let mut session = Session {
            state: app(&common, &args).await.unwrap(),
            sender,
            subscriptions: SubscriptionManager::new(),
            addr: ClientAddr::new("127.0.0.1:1".parse().unwrap(), None),
        };
        for &(request, expected, receivers) in requests {
            assert!(
                session
                    .receive(&mut relay, &client_encoder.text(request))
                    .await
            );
            let mut buffer = [0; 4096];
            let n = tokio::time::timeout(Duration::from_secs(2), reader.read(&mut buffer))
                .await
                .unwrap()
                .unwrap();
            let mut input = &buffer[..n];
            let Some(nostrwire::client::Received::Message { text, .. }) =
                client.receive(&mut input)
            else {
                panic!("missing reply to {request}");
            };
            let reply: serde_json::Value = serde_json::from_str(&text).unwrap();
            assert_eq!(reply[0], expected, "{request} returned {text}");
            let request: serde_json::Value = serde_json::from_str(request).unwrap();
            assert_eq!(reply[1], request[1]);
            assert_eq!(
                session.state.writer.ephemeral_events.receiver_count(),
                receivers,
                "{request}"
            );
            assert!(input.is_empty());
        }
        session.subscriptions.close_all(session.addr.clone()).await;
        std::fs::remove_dir_all(&common.db_path).unwrap();
    }

    #[tokio::test]
    async fn rejected_replacement_stops_the_previous_subscription() {
        let subscribe = (r#"["REQ","a",{"search":"hello","limit":0}]"#, "EOSE", 1);
        let next = (r#"["REQ","b",{"search":"other"}]"#, "EOSE", 1);
        for rejected in [
            r#"["REQ","a",{}]"#,
            r#"["REQ","a",{"search":"x"},{"search":"y"},{"search":"z"}]"#,
            r#"["REQ","a",{"kinds":"invalid"}]"#,
        ] {
            check_subscription_replies(&[subscribe, (rejected, "CLOSED", 0), next]).await;
        }
    }

    #[tokio::test]
    async fn finished_subscriptions_release_their_slots() {
        check_subscription_replies(&[
            (
                r#"["REQ","bad",{"search":"hello","unknown":1}]"#,
                "CLOSED",
                0,
            ),
            (r#"["REQ","empty",{"kinds":[]}]"#, "EOSE", 0),
            (r#"["REQ","a",{"search":"hello","limit":0}]"#, "EOSE", 1),
            (r#"["REQ","a",{"search":"world"}]"#, "EOSE", 1),
            (r#"["REQ","b",{"search":"other"}]"#, "CLOSED", 1),
        ])
        .await;
    }

    #[tokio::test]
    async fn only_subscribe_to_ephemeral_events_when_a_filter_can_match_them() {
        check_subscription_replies(&[
            (r#"["REQ","a",{"search":"hello","kinds":[1]}]"#, "EOSE", 0),
            (
                r#"["REQ","a",{"search":"hello","kinds":[1,20000]}]"#,
                "EOSE",
                1,
            ),
            (
                r#"["REQ","a",{"search":"hello","kinds":[30023]}]"#,
                "EOSE",
                0,
            ),
            (
                r#"["REQ","a",{"search":"a","kinds":[1]},{"search":"b","kinds":[29999]}]"#,
                "EOSE",
                1,
            ),
            (r#"["REQ","a",{"search":"hello"}]"#, "EOSE", 1),
        ])
        .await;
    }

    #[tokio::test]
    async fn event_messages_are_rejected_by_default() {
        check_event_submission(false).await;
    }

    #[tokio::test]
    async fn event_messages_are_accepted_when_enabled() {
        check_event_submission(true).await;
    }

    async fn check_event_submission(allow_client_events: bool) {
        let _slot = SERVER_TEST_SLOTS.acquire().await.unwrap();
        let listener = match tokio::net::TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
                println!("skipping EVENT submission test: {err}");
                return;
            }
            Err(err) => panic!("failed to bind test listener: {err}"),
        };
        let addr = listener.local_addr().unwrap();
        let db_path = std::env::temp_dir()
            .join(format!(
                "searchnos-db-event-test-{}",
                getrandom::u64().unwrap()
            ))
            .display()
            .to_string();
        let common = CommonArgs {
            db_path,
            compact_workers: None,
        };
        let mut args = default_serve_args(addr.port());
        args.allow_client_events = allow_client_events;
        let app = app(&common, &args).await.unwrap();
        let server = tokio::spawn(async move {
            serve(listener, app).await.unwrap();
        });

        tokio::task::spawn_blocking(move || {
            let (mut socket, _) = tungstenite::connect(format!("ws://{addr}")).unwrap();
            let keys = nostr_sdk::prelude::Keys::generate();
            let event = nostr_sdk::prelude::EventBuilder::new(Kind::TextNote, "hello")
                .finalize(&keys)
                .unwrap();
            let mut submit = |event_json: serde_json::Value| -> serde_json::Value {
                socket
                    .send(tungstenite::Message::Text(
                        serde_json::json!(["EVENT", event_json]).to_string().into(),
                    ))
                    .unwrap();
                serde_json::from_str(&socket.read().unwrap().to_string()).unwrap()
            };
            let expected_message = if allow_client_events {
                ""
            } else {
                "blocked: writes disabled"
            };
            assert_eq!(
                submit(serde_json::to_value(&event).unwrap()),
                serde_json::json!(["OK", event.id, allow_client_events, expected_message])
            );

            if allow_client_events {
                let mut invalid_event = serde_json::to_value(&event).unwrap();
                invalid_event["content"] = serde_json::json!("modified");
                let response = submit(invalid_event);
                assert_eq!(response[0], "OK");
                assert_eq!(response[1], event.id.to_hex());
                assert_eq!(response[2], false);
                assert!(response[3].as_str().unwrap().starts_with("invalid:"));

                for field in ["ids", "authors", "kinds", "#t"] {
                    let mut filter = serde_json::json!({"search": "hello"});
                    filter[field] = serde_json::json!([]);
                    socket
                        .send(tungstenite::Message::Text(
                            serde_json::json!(["REQ", "empty", filter])
                                .to_string()
                                .into(),
                        ))
                        .unwrap();
                    let response: serde_json::Value =
                        serde_json::from_str(&socket.read().unwrap().to_string()).unwrap();
                    assert_eq!(response, serde_json::json!(["EOSE", "empty"]));
                }

                socket
                    .send(tungstenite::Message::Text(
                        serde_json::json!([
                            "REQ",
                            "test",
                            {"kinds": []},
                            {"ids": [event.id], "search": "hello"}
                        ])
                        .to_string()
                        .into(),
                    ))
                    .unwrap();
                let response: serde_json::Value =
                    serde_json::from_str(&socket.read().unwrap().to_string()).unwrap();
                assert_eq!(response, serde_json::json!(["EVENT", "test", event]));
                let eose: serde_json::Value =
                    serde_json::from_str(&socket.read().unwrap().to_string()).unwrap();
                assert_eq!(eose, serde_json::json!(["EOSE", "test"]));
                check_ephemeral_delivery(addr, &mut socket, &keys);
            }
        })
        .await
        .unwrap();

        server.abort();
        let _ = server.await;
        std::fs::remove_dir_all(&common.db_path).unwrap();
    }

    fn check_ephemeral_delivery(
        addr: SocketAddr,
        publisher: &mut tungstenite::WebSocket<
            tungstenite::stream::MaybeTlsStream<std::net::TcpStream>,
        >,
        keys: &nostr_sdk::prelude::Keys,
    ) {
        let (mut subscriber, _) = tungstenite::connect(format!("ws://{addr}")).unwrap();
        if let tungstenite::stream::MaybeTlsStream::Plain(stream) = subscriber.get_ref() {
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
        }
        let send = |socket: &mut tungstenite::WebSocket<_>, message: serde_json::Value| {
            socket
                .send(tungstenite::Message::Text(message.to_string().into()))
                .unwrap();
        };
        let read = |socket: &mut tungstenite::WebSocket<_>| {
            serde_json::from_str::<serde_json::Value>(&socket.read().unwrap().to_string()).unwrap()
        };

        send(
            &mut subscriber,
            serde_json::json!(["REQ", "live", {"kinds": [20000], "search": "WORLD hello", "limit": 0}]),
        );
        assert_eq!(read(&mut subscriber), serde_json::json!(["EOSE", "live"]));

        let kind = Kind::from(20000);
        let non_matching = nostr_sdk::prelude::EventBuilder::new(kind, "hello")
            .finalize(keys)
            .unwrap();
        let matching = nostr_sdk::prelude::EventBuilder::new(kind, "ＨＥＬＬＯ world")
            .finalize(keys)
            .unwrap();
        for event in [&non_matching, &matching] {
            send(publisher, serde_json::json!(["EVENT", event]));
            assert_eq!(
                read(publisher),
                serde_json::json!(["OK", event.id, true, ""])
            );
        }
        assert_eq!(
            read(&mut subscriber),
            serde_json::json!(["EVENT", "live", matching])
        );

        send(
            &mut subscriber,
            serde_json::json!(["REQ", "snapshot", {"kinds": [20000], "search": "hello"}]),
        );
        assert_eq!(
            read(&mut subscriber),
            serde_json::json!(["EOSE", "snapshot"])
        );
    }

    /// A blocking nostrwire client, which offers permessage-deflate.
    struct WireClient {
        socket: TcpStream,
        connection: nostrwire::client::Connection,
        encoder: nostrwire::client::Encoder,
        received: std::collections::VecDeque<String>,
    }

    impl WireClient {
        fn connect(addr: SocketAddr) -> Self {
            use nostrwire::client::{Connection, Received};
            let mut connection = Connection::new(&format!("ws://{addr}/"), [0; 32]).unwrap();
            let mut socket = TcpStream::connect(addr).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            socket.write_all(&connection.request()).unwrap();
            let mut buffer = [0; 4096];
            loop {
                let n = socket.read(&mut buffer).unwrap();
                assert!(n > 0, "relay closed during handshake");
                let mut input = &buffer[..n];
                if let Some(Received::Opened { encoder, .. }) = connection.receive(&mut input) {
                    assert!(input.is_empty());
                    return Self {
                        socket,
                        connection,
                        encoder,
                        received: Default::default(),
                    };
                }
            }
        }

        fn send(&mut self, text: &str) {
            let frame = self.encoder.text(text);
            self.socket.write_all(&frame).unwrap();
        }

        fn read(&mut self) -> serde_json::Value {
            use nostrwire::client::Received;
            let mut buffer = [0; 4096];
            loop {
                if let Some(text) = self.received.pop_front() {
                    return serde_json::from_str(&text).unwrap();
                }
                let n = self.socket.read(&mut buffer).unwrap();
                assert!(n > 0, "relay closed the connection");
                let mut input = &buffer[..n];
                while let Some(received) = self.connection.receive(&mut input) {
                    match received {
                        Received::Message { text, .. } => self.received.push_back(text),
                        Received::Write(bytes) => self.socket.write_all(&bytes).unwrap(),
                        other => panic!("unexpected {other:?}"),
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn compressed_connection_serves_concurrent_subscriptions() {
        let _slot = SERVER_TEST_SLOTS.acquire().await.unwrap();
        let listener = match tokio::net::TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
                println!("skipping compressed connection test: {err}");
                return;
            }
            Err(err) => panic!("failed to bind test listener: {err}"),
        };
        let addr = listener.local_addr().unwrap();
        let common = CommonArgs {
            db_path: std::env::temp_dir()
                .join(format!(
                    "searchnos-db-deflate-test-{}",
                    getrandom::u64().unwrap()
                ))
                .display()
                .to_string(),
            compact_workers: None,
        };
        let mut args = default_serve_args(addr.port());
        args.allow_client_events = true;
        let server = tokio::spawn(serve(listener, app(&common, &args).await.unwrap()));

        tokio::task::spawn_blocking(move || {
            let mut client = WireClient::connect(addr);
            assert!(
                client.encoder.compresses(),
                "permessage-deflate was not agreed"
            );
            let keys = nostr_sdk::prelude::Keys::generate();
            let mut ids = std::collections::BTreeSet::new();
            for i in 0..30 {
                let event = nostr_sdk::prelude::EventBuilder::new(
                    Kind::TextNote,
                    format!("compressed note {i}"),
                )
                .finalize(&keys)
                .unwrap();
                client.send(&nostrwire::ClientMessage::event_json(&event.as_json()));
                assert_eq!(client.read(), serde_json::json!(["OK", event.id, true, ""]));
                ids.insert(event.id.to_hex());
            }

            let subscriptions = ["a", "b", "c"];
            for subscription in subscriptions {
                client.send(
                    &serde_json::json!(["REQ", subscription, {"search": "compressed note"}])
                        .to_string(),
                );
            }
            let mut events: std::collections::BTreeMap<String, std::collections::BTreeSet<String>> =
                Default::default();
            let mut open = subscriptions.len();
            while open > 0 {
                let message = client.read();
                let subscription = message[1].as_str().unwrap().to_owned();
                match message[0].as_str().unwrap() {
                    "EVENT" => {
                        let id = message[2]["id"].as_str().unwrap().to_owned();
                        events.entry(subscription).or_default().insert(id);
                    }
                    "EOSE" => open -= 1,
                    other => panic!("unexpected {other}: {message}"),
                }
            }
            for subscription in subscriptions {
                assert_eq!(events[subscription], ids, "subscription {subscription}");
            }
        })
        .await
        .unwrap();

        server.abort();
        let _ = server.await;
        std::fs::remove_dir_all(&common.db_path).unwrap();
    }

    #[tokio::test]
    async fn import_respects_fetch_kinds() {
        use std::fs::{self, File};

        let temp_dir = std::env::temp_dir().join(format!(
            "searchnos-import-test-{}",
            getrandom::u64().unwrap()
        ));
        fs::create_dir_all(&temp_dir).unwrap();

        let db_path = temp_dir.join("db").display().to_string();
        let import_path = temp_dir.join("events.jsonl");

        let keys = nostr_sdk::prelude::Keys::generate();
        let allowed_event = nostr_sdk::prelude::EventBuilder::new(Kind::TextNote, "こんにちは")
            .finalize(&keys)
            .unwrap();
        let skipped_event = nostr_sdk::prelude::EventBuilder::new(Kind::Metadata, "{}")
            .finalize(&keys)
            .unwrap();

        let mut file = File::create(&import_path).unwrap();
        write!(
            file,
            " \n{}\r\n\n{}",
            skipped_event.as_json(),
            allowed_event.as_json()
        )
        .unwrap();

        let summary = import_blocking(
            CommonArgs {
                db_path: db_path.clone(),
                compact_workers: None,
            },
            ImportArgs {
                import_path: import_path.display().to_string(),
                fetch_kinds: vec![Kind::TextNote.as_u16().to_string()],
            },
        )
        .unwrap();

        assert_eq!(summary.inserted, 1);
        assert_eq!(summary.skipped_kind, 1);

        fs::remove_dir_all(temp_dir).unwrap();
    }

    #[test]
    fn import_reports_physical_line_after_blank_lines() {
        let dir =
            std::env::temp_dir().join(format!("searchnos-lines-{}", getrandom::u64().unwrap()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("events.jsonl");
        std::fs::write(&file, "\r\n{\"kind\":20000}\n  \ninvalid").unwrap();
        let err = import_blocking(
            CommonArgs {
                db_path: dir.join("db").display().to_string(),
                compact_workers: None,
            },
            ImportArgs {
                import_path: file.display().to_string(),
                fetch_kinds: vec![],
            },
        )
        .unwrap_err();
        assert_eq!(err.to_string(), "failed to parse event at line 4");
        std::fs::remove_dir_all(dir).unwrap();
    }
}
