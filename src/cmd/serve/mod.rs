mod http;
mod websocket;

#[cfg(test)]
mod tests;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use anyhow::Context;
use searchnos::app_state::AppState;
use searchnos::config::{DEFAULT_FETCH_KINDS, parse_fetch_kinds, parse_src_relays};
use searchnos::db_adapter::open_db_with_snapshot_workers;
use searchnos::index::authors::AuthorFilter;
use searchnos::index::fetcher::spawn_fetcher;
use searchnos::index::handlers::EventWriter;
use searchnos::maintenance::{negentropy_relays, spawn_negentropy_reconciler};
use searchnos_db::SearchnosDB;
use tokio::net::TcpListener;

use crate::cli::{CommonArgs, ServeArgs};

pub async fn run(common: CommonArgs, args: ServeArgs) -> anyhow::Result<()> {
    let state = app(&common, &args).await?;

    let addr = SocketAddr::from(([0, 0, 0, 0], args.port));
    tracing::info!("listening on {}", addr);
    let listener = TcpListener::bind(addr).await?;
    serve(listener, state).await
}

async fn app(common: &CommonArgs, args: &ServeArgs) -> anyhow::Result<Arc<AppState>> {
    let version = format!(
        "v{}-{}",
        env!("CARGO_PKG_VERSION"),
        env!("GIT_HASH").chars().take(7).collect::<String>()
    );
    tracing::info!("{} {}", env!("CARGO_PKG_NAME"), version);

    let authors = match (&args.social_graph, args.graph_root) {
        (None, None) => AuthorFilter::default(),
        (Some(path), Some(root)) => {
            let bytes =
                std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
            AuthorFilter::from_snapshot(root.into_bytes(), &bytes)?
        }
        _ => anyhow::bail!("--social-graph and --graph-root must be used together"),
    };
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
        authors: authors.clone(),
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
        spawn_fetcher(
            &app_state.writer,
            src_relays,
            fetch_kinds.clone(),
            authors.clone(),
        );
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
        authors,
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
                tokio::spawn(websocket::handle_socket(
                    reader,
                    writer,
                    socket_addr,
                    state.clone(),
                ));
            }
            Err(err) => {
                tracing::warn!(error = %err, "failed to accept connection");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}
