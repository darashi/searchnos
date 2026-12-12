use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use anyhow::anyhow;
use nostrwire::{ClientMessage, Event, Filter, RelayMessage, SubscriptionId};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Duration, Instant, sleep, timeout_at};

use crate::app_state::AppState;
use crate::index::handlers::handle_update;
use crate::relay_client::RelayClient;

const LOG_TARGET: &str = "fetcher";
const RESTART_DELAY: Duration = Duration::from_secs(5);
const PING_INTERVAL: Duration = Duration::from_secs(55);
/// Reconnect when the relay does not answer a Ping within this long.
const PONG_TIMEOUT: Duration = Duration::from_secs(30);
/// Events from several relays arrive more than once. Remember this many IDs.
const SEEN_CAPACITY: usize = 100_000;

pub fn spawn_fetcher(
    state: Arc<AppState>,
    relays: Vec<String>,
    kinds: Vec<u16>,
) -> Option<JoinHandle<()>> {
    if relays.is_empty() {
        return None;
    }

    tracing::info!(target: LOG_TARGET, relays = ?relays, kinds = ?kinds, "starting");
    let (events_tx, events_rx) = mpsc::channel(1024);
    for relay in relays {
        let events_tx = events_tx.clone();
        let kinds = kinds.clone();
        tokio::spawn(async move {
            loop {
                match run_relay(&relay, &kinds, &events_tx).await {
                    Ok(()) => return,
                    Err(err) => tracing::warn!(
                        target: LOG_TARGET,
                        relay = %relay,
                        error = %err,
                        restart_delay_seconds = RESTART_DELAY.as_secs(),
                        "relay connection ended; reconnecting"
                    ),
                }
                sleep(RESTART_DELAY).await;
            }
        });
    }

    Some(tokio::spawn(ingest(events_rx, async move |event| {
        handle_update(state.clone(), event).await
    })))
}

async fn ingest(
    mut events: mpsc::Receiver<(String, Arc<Event>)>,
    mut update: impl AsyncFnMut(&Event) -> anyhow::Result<()>,
) {
    let mut seen = HashSet::new();
    let mut order = VecDeque::new();
    while let Some((relay, event)) = events.recv().await {
        if seen.contains(&event.id) {
            continue;
        }
        tracing::debug!(
            target: LOG_TARGET,
            relay = %relay,
            id = %nostrwire::hex::encode(&event.id),
            kind = event.kind,
            "received event"
        );

        if let Err(err) = update(&event).await {
            tracing::error!(
                target: LOG_TARGET,
                id = %nostrwire::hex::encode(&event.id),
                error = %err,
                "failed to ingest event"
            );
            continue;
        }

        seen.insert(event.id);
        order.push_back(event.id);
        if order.len() > SEEN_CAPACITY
            && let Some(oldest) = order.pop_front()
        {
            seen.remove(&oldest);
        }
    }
}

/// Stream new events of `kinds` from one relay. Returns Ok only when ingestion has stopped.
async fn run_relay(
    relay: &str,
    kinds: &[u16],
    events: &mpsc::Sender<(String, Arc<Event>)>,
) -> anyhow::Result<()> {
    if kinds.is_empty() {
        return Err(anyhow!("fetcher requires at least one kind"));
    }

    let mut client = RelayClient::connect(relay).await?;
    tracing::info!(target: LOG_TARGET, relay = %relay, "connected");
    let subscription = SubscriptionId::new("searchnos-fetch")?;
    let filter = Filter {
        kinds: Some(kinds.iter().copied().collect()),
        limit: Some(0),
        ..Filter::default()
    };
    client
        .send(&ClientMessage::req(subscription.clone(), filter.clone()))
        .await?;
    tracing::info!(target: LOG_TARGET, relay = %relay, "subscribed");

    let mut next_ping = Instant::now() + PING_INTERVAL;
    loop {
        let now = Instant::now();
        let pong_deadline = client.pong_deadline(PONG_TIMEOUT);
        if pong_deadline.is_some_and(|deadline| now >= deadline) {
            return Err(anyhow!("no pong within {}s", PONG_TIMEOUT.as_secs()));
        }
        if now >= next_ping {
            client.ping().await?;
            next_ping = now + PING_INTERVAL;
            continue;
        }
        let wake = pong_deadline.map_or(next_ping, |deadline| deadline.min(next_ping));
        let message = match timeout_at(wake, client.recv()).await {
            Ok(message) => message?,
            Err(_) => continue,
        };

        match message {
            RelayMessage::Event {
                subscription: id,
                event,
            } if id == subscription && filter.matches(&event) => {
                if let Err(err) = event.verify() {
                    tracing::warn!(
                        target: LOG_TARGET,
                        relay = %relay,
                        id = %nostrwire::hex::encode(&event.id),
                        error = %err,
                        "event failed verification"
                    );
                    continue;
                }
                if events.send((relay.to_owned(), event)).await.is_err() {
                    return Ok(());
                }
            }
            RelayMessage::Closed {
                subscription: id,
                message,
                ..
            } if id == subscription => {
                return Err(anyhow!("subscription closed: {message}"));
            }
            RelayMessage::Notice(message) => {
                tracing::debug!(target: LOG_TARGET, relay = %relay, %message, "notice");
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ignores_unrequested_kinds() {
        let note = crate::test_event(1, "note");
        let metadata = crate::test_event(0, "{}");
        let relay =
            crate::relay_client::tests::fake_relay(true, vec![note, metadata.clone()]).await;
        let (tx, mut rx) = mpsc::channel(2);
        let err = run_relay(&relay, &[0], &tx).await.unwrap_err();
        assert!(err.to_string().contains("test complete"));
        assert_eq!(rx.try_recv().unwrap().1.id, metadata.id);
        assert!(rx.is_empty());
    }

    #[tokio::test]
    async fn retries_failed_event_but_skips_duplicates_after_success() {
        let event = Arc::new(crate::test_event(1, "retry"));
        let (tx, rx) = mpsc::channel(3);
        for relay in ["first", "second", "third"] {
            tx.send((relay.to_owned(), event.clone())).await.unwrap();
        }
        drop(tx);

        let mut attempts = 0;
        ingest(rx, async |_| {
            attempts += 1;
            if attempts == 1 {
                anyhow::bail!("temporary write failure");
            }
            Ok(())
        })
        .await;
        assert_eq!(attempts, 2);
    }
}
