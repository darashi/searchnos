mod events;
mod http;

use std::net::SocketAddr;
use std::num::NonZeroUsize;

use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use super::{app, serve};
use crate::cli::{CommonArgs, ServeArgs};

// Each test database maps 10 TiB of virtual address space for its visibility index.
pub(super) static SERVER_TEST_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

pub(super) fn test_common() -> CommonArgs {
    CommonArgs {
        db_path: std::env::temp_dir()
            .join(format!("searchnos-test-{}", getrandom::u64().unwrap()))
            .display()
            .to_string(),
        compact_workers: None,
    }
}

pub(super) fn default_serve_args(port: u16) -> ServeArgs {
    ServeArgs {
        port,
        allow_client_events: false,
        social_graph: None,
        graph_root: None,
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

struct TestServer {
    addr: SocketAddr,
    common: CommonArgs,
    task: JoinHandle<anyhow::Result<()>>,
}

impl TestServer {
    async fn start(common: CommonArgs, allow_client_events: bool) -> Option<Self> {
        let mut args = default_serve_args(0);
        args.allow_client_events = allow_client_events;
        Self::start_with_args(common, args).await
    }

    async fn start_with_args(common: CommonArgs, mut args: ServeArgs) -> Option<Self> {
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
                println!("skipping server test: {err}");
                return None;
            }
            Err(err) => panic!("failed to bind test listener: {err}"),
        };
        let addr = listener.local_addr().unwrap();
        args.port = addr.port();
        let state = app(&common, &args).await.unwrap();
        let task = tokio::spawn(serve(listener, state));
        Some(Self { addr, common, task })
    }

    async fn stop(self) {
        self.task.abort();
        let _ = self.task.await;
        std::fs::remove_dir_all(self.common.db_path).unwrap();
    }
}
