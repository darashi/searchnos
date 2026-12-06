use std::future::pending;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use nostr_sdk::prelude::Kind;
use searchnos_db::SearchnosDB;
use tokio::time::{Interval, MissedTickBehavior};
use tracing::{info, warn};

use crate::negentropy_sync;

/// Runs negentropy reconcile on SIGUSR2 and, when `interval` is set, periodically.
/// The first periodic run happens one interval after startup, so repeated
/// restarts do not trigger a reconcile each time.
pub fn spawn_negentropy_reconciler(
    db: Arc<SearchnosDB>,
    relays: Vec<String>,
    days: u64,
    interval: Option<Duration>,
    kinds: Vec<Kind>,
) {
    tokio::spawn(async move {
        let mut usr2 = Usr2::new();
        let mut ticker = if relays.is_empty() {
            if interval.is_some() {
                warn!("negentropy interval is set but no negentropy relays are configured");
            }
            None
        } else {
            interval.map(periodic_ticker)
        };
        let running = Arc::new(AtomicBool::new(false));

        loop {
            let trigger = tokio::select! {
                _ = usr2.recv() => "signal",
                _ = tick(&mut ticker) => "interval",
            };
            if relays.is_empty() {
                warn!("received SIGUSR2 but no negentropy relays are configured");
                continue;
            }
            if running
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                info!(trigger, "negentropy reconcile already running");
                continue;
            }

            let db = db.clone();
            let relays = relays.clone();
            let kinds = kinds.clone();
            let running = running.clone();
            thread::Builder::new()
                .name("searchnos-negentropy".to_owned())
                .spawn(move || {
                    let started_at = Instant::now();
                    let unix_days = recent_unix_days(days);
                    let kind_list: Vec<u16> = kinds.iter().map(|kind| u16::from(*kind)).collect();
                    info!(
                        trigger,
                        days,
                        kinds = ?kind_list,
                        "starting negentropy reconcile"
                    );
                    if let Err(err) =
                        negentropy_sync::reconcile_unix_days(db, &relays, &unix_days, &kinds)
                    {
                        warn!(%err, "negentropy reconcile failed");
                    }
                    info!(
                        trigger,
                        relays = relays.len(),
                        days = unix_days.len(),
                        elapsed_ms = started_at.elapsed().as_millis(),
                        "finished negentropy reconcile"
                    );
                    running.store(false, Ordering::Release);
                })
                .expect("spawn negentropy reconcile thread");
        }
    });
}

fn periodic_ticker(period: Duration) -> Interval {
    let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticker
}

async fn tick(ticker: &mut Option<Interval>) {
    match ticker {
        Some(ticker) => {
            ticker.tick().await;
        }
        None => pending().await,
    }
}

#[cfg(unix)]
struct Usr2(Option<tokio::signal::unix::Signal>);

#[cfg(unix)]
impl Usr2 {
    fn new() -> Self {
        use tokio::signal::unix::{SignalKind, signal};

        match signal(SignalKind::user_defined2()) {
            Ok(signal) => Self(Some(signal)),
            Err(err) => {
                warn!(%err, "failed to listen for SIGUSR2");
                Self(None)
            }
        }
    }

    async fn recv(&mut self) {
        if let Some(signal) = &mut self.0 {
            if signal.recv().await.is_some() {
                return;
            }
            self.0 = None;
        }
        pending().await
    }
}

#[cfg(not(unix))]
struct Usr2;

#[cfg(not(unix))]
impl Usr2 {
    fn new() -> Self {
        Self
    }

    async fn recv(&mut self) {
        pending().await
    }
}

pub fn negentropy_relays(relays: Vec<String>) -> Vec<String> {
    relays
        .into_iter()
        .map(|relay| relay.trim().to_owned())
        .filter(|relay| !relay.is_empty())
        .collect()
}

fn recent_unix_days(days: u64) -> Vec<u64> {
    let today = SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs() / 86_400)
        .unwrap_or(0);
    (0..days)
        .filter_map(|offset| today.checked_sub(offset))
        .collect()
}
