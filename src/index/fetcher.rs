use std::sync::Arc;

use anyhow::anyhow;
use nostrwire::{ClientMessage, Event, Filter, RelayMessage, SubscriptionId};
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant, sleep, timeout_at};

use crate::index::authors::AuthorFilter;
use crate::index::handlers::{EventWriter, Source};
use crate::relay_client::RelayClient;

const LOG_TARGET: &str = "fetcher";
const RESTART_DELAY: Duration = Duration::from_secs(5);
const PING_INTERVAL: Duration = Duration::from_secs(55);
/// Reconnect when the relay does not answer a Ping within this long.
const PONG_TIMEOUT: Duration = Duration::from_secs(30);

pub fn spawn_fetcher(
    writer: &EventWriter,
    relays: Vec<String>,
    kinds: Vec<u16>,
    authors: AuthorFilter,
) {
    tracing::info!(target: LOG_TARGET, relays = ?relays, kinds = ?kinds, "starting");
    for relay in relays {
        let relay: Arc<str> = relay.into();
        let events_tx = writer.sender.clone();
        let kinds = kinds.clone();
        let authors = authors.clone();
        tokio::spawn(async move {
            loop {
                match run_relay(&relay, &kinds, &events_tx, &authors).await {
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
}

/// Stream new events of `kinds` from one relay. Returns Ok only when ingestion has stopped.
async fn run_relay(
    relay: &Arc<str>,
    kinds: &[u16],
    events: &mpsc::Sender<(Source, Arc<Event>)>,
    authors: &AuthorFilter,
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
            } if id == subscription && filter.matches(&event) && authors.allows(&event) => {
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
                if events
                    .send((Source::Relay(relay.clone()), event))
                    .await
                    .is_err()
                {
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
    async fn filters_the_live_stream_before_queueing() {
        let outside = crate::test_event(1, "outside");
        let inside = crate::test_event(1, "inside");
        let filter = crate::index::authors::filter_for(inside.pubkey);
        let relay =
            crate::relay_client::tests::fake_relay(true, vec![outside, inside.clone()]).await;
        let (tx, mut rx) = mpsc::channel(2);
        let err = run_relay(&relay.into(), &[1], &tx, &filter)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("test complete"));
        assert_eq!(rx.try_recv().unwrap().1.id, inside.id);
        assert!(rx.is_empty());
    }

    #[tokio::test]
    async fn ignores_unrequested_kinds() {
        let note = crate::test_event(1, "note");
        let metadata = crate::test_event(0, "{}");
        let relay =
            crate::relay_client::tests::fake_relay(true, vec![note, metadata.clone()]).await;
        let (tx, mut rx) = mpsc::channel(2);
        let err = run_relay(&relay.into(), &[0], &tx, &AuthorFilter::default())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("test complete"));
        assert_eq!(rx.try_recv().unwrap().1.id, metadata.id);
        assert!(rx.is_empty());
    }
}
