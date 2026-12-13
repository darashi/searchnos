use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use anyhow::anyhow;
use nostrwire::{Event, KindClass};
use searchnos_db::SearchnosDB;
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::db_adapter::insert_event_json;
use crate::search::ephemeral::EphemeralEvent;

const QUEUE_CAPACITY: usize = 1024;
/// Events from several relays arrive more than once. Remember this many IDs.
const SEEN_CAPACITY: usize = 100_000;

pub(super) enum Source {
    Relay(Arc<str>),
    Client(oneshot::Sender<anyhow::Result<()>>),
}

pub struct EventWriter {
    pub ephemeral_events: broadcast::Sender<Arc<EphemeralEvent>>,
    pub(super) sender: mpsc::Sender<(Source, Arc<Event>)>,
}

impl EventWriter {
    pub fn spawn(db: Arc<SearchnosDB>) -> std::io::Result<Self> {
        let (sender, receiver) = mpsc::channel(QUEUE_CAPACITY);
        let (ephemeral_events, _) = broadcast::channel(1024);
        let broadcasts = ephemeral_events.clone();
        std::thread::Builder::new()
            .name("searchnos-writer".to_owned())
            .spawn(move || {
                ingest(receiver, |event| {
                    if KindClass::of(event.kind) == KindClass::Ephemeral {
                        let _ = broadcasts
                            .send(Arc::new(EphemeralEvent::new(Arc::unwrap_or_clone(event))));
                        Ok(())
                    } else {
                        insert_event_json(&db, &event.to_json())
                    }
                })
            })?;
        Ok(Self {
            sender,
            ephemeral_events,
        })
    }

    /// Ephemeral client events can be delivered without waiting for disk writes.
    pub async fn submit(&self, event: Event) -> anyhow::Result<()> {
        if KindClass::of(event.kind) == KindClass::Ephemeral {
            let _ = self
                .ephemeral_events
                .send(Arc::new(EphemeralEvent::new(event)));
            return Ok(());
        }
        let (reply, result) = oneshot::channel();
        self.sender
            .send((Source::Client(reply), Arc::new(event)))
            .await
            .map_err(|_| anyhow!("event writer stopped"))?;
        result.await?
    }
}

fn ingest(
    mut events: mpsc::Receiver<(Source, Arc<Event>)>,
    mut update: impl FnMut(Arc<Event>) -> anyhow::Result<()>,
) {
    let mut seen = HashSet::new();
    let mut order = VecDeque::new();
    while let Some((source, event)) = events.blocking_recv() {
        let relay = match source {
            Source::Client(reply) => {
                let _ = reply.send(update(event));
                continue;
            }
            Source::Relay(relay) => relay,
        };
        let id = event.id;
        if seen.contains(&id) {
            continue;
        }
        tracing::debug!(
            target: "fetcher",
            relay = %relay,
            id = %nostrwire::hex::encode(&id),
            kind = event.kind,
            "received event"
        );

        if let Err(err) = update(event) {
            tracing::error!(
                target: "fetcher",
                id = %nostrwire::hex::encode(&id),
                error = %err,
                "failed to ingest event"
            );
            continue;
        }

        seen.insert(id);
        order.push_back(id);
        if order.len() > SEEN_CAPACITY
            && let Some(oldest) = order.pop_front()
        {
            seen.remove(&oldest);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_each_client_result_even_for_repeated_ids() {
        let event = Arc::new(crate::test_event(1, "client"));
        let (tx, rx) = mpsc::channel(3);
        tx.try_send((Source::Relay("relay".into()), event.clone()))
            .unwrap();
        let replies = [(); 2].map(|_| {
            let (reply, result) = oneshot::channel();
            tx.try_send((Source::Client(reply), event.clone())).unwrap();
            result
        });
        drop(tx);

        let mut attempts = 0;
        ingest(rx, |_| {
            attempts += 1;
            anyhow::ensure!(attempts != 2, "write failed");
            Ok(())
        });
        let [first, second] = replies;
        assert_eq!(
            first.blocking_recv().unwrap().unwrap_err().to_string(),
            "write failed"
        );
        second.blocking_recv().unwrap().unwrap();
    }

    #[test]
    fn retries_failed_event_but_skips_duplicates_after_success() {
        let event = Arc::new(crate::test_event(1, "retry"));
        let (tx, rx) = mpsc::channel(3);
        for relay in ["first", "second", "third"] {
            tx.try_send((Source::Relay(relay.into()), event.clone()))
                .unwrap();
        }
        drop(tx);

        let mut attempts = 0;
        ingest(rx, |_| {
            attempts += 1;
            if attempts == 1 {
                anyhow::bail!("temporary write failure");
            }
            Ok(())
        });
        assert_eq!(attempts, 2);
    }
}
