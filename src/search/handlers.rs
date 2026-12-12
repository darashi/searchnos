use crate::app_state::AppState;
use crate::client_addr::ClientAddr;
use crate::relay_sender::RelaySender;
use nostrwire::{Event, Filter, Filters, KindClass, SubscriptionId};
use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;
use tracing::Instrument;
use unicode_normalization::UnicodeNormalization;

pub const DEFAULT_SEARCH_LIMIT: u64 = 100;
pub const MAX_SEARCH_LIMIT: u64 = 1000;
const SECONDS_PER_DAY: u64 = 86_400;

struct SubscriptionHandle {
    cancel: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl SubscriptionHandle {
    async fn shutdown(self, id: &SubscriptionId) {
        let _ = self.cancel.send(true);
        if let Err(err) = self.task.await {
            tracing::debug!(error = %err, subscription = %id, "subscription task terminated with error");
        }
    }
}

#[derive(Default)]
pub struct SubscriptionManager {
    active: HashMap<SubscriptionId, SubscriptionHandle>,
}

impl SubscriptionManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn stop(&mut self, id: &SubscriptionId) {
        if let Some(handle) = self.active.remove(id) {
            handle.shutdown(id).await;
        }
    }

    pub async fn close_all(&mut self, addr: ClientAddr) {
        for (id, handle) in self.active.drain() {
            log_close(&addr, &id);
            handle.shutdown(&id).await;
        }
    }
}

async fn wait_for_cancel(cancel_rx: &mut watch::Receiver<bool>) {
    loop {
        if *cancel_rx.borrow() {
            return;
        }

        if cancel_rx.changed().await.is_err() {
            return;
        }
    }
}

fn spawn_subscription_task(
    state: Arc<AppState>,
    sender: RelaySender,
    subscription_id: SubscriptionId,
    filters: Filters,
    mut cancel_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        if *cancel_rx.borrow() {
            return;
        }
        if filters.is_empty() {
            if let Err(err) = send_eose(&sender, &subscription_id).await {
                tracing::warn!(error = %err, subscription = %subscription_id, "failed to deliver EOSE");
            }
            return;
        }

        let mut ephemeral_events = state.ephemeral_events.subscribe();
        let started_at = Instant::now();
        let filters_json = filters.to_json();
        let mut subscription = match state.db.clone().subscribe(&filters_json) {
            Ok(subscription) => subscription,
            Err(err) => {
                let message = format!("error: failed to subscribe: {err}");
                if let Err(send_err) = send_closed(&sender, &subscription_id, &message).await {
                    tracing::warn!(
                        error = %send_err,
                        subscription = %subscription_id,
                        "failed to deliver CLOSED"
                    );
                }
                return;
            }
        };

        let mut hits = 0usize;
        let mut snapshot_complete = false;

        loop {
            tokio::select! {
                item = subscription.next() => {
                    match item {
                        Some(searchnos_db::StreamItem::Event(event_json)) => {
                            if !snapshot_complete {
                                if is_ephemeral_event_json(&event_json) {
                                    continue;
                                }
                                hits += 1;
                            }
                            if let Err(err) = send_event_json(&sender, &subscription_id, event_json).await {
                                tracing::warn!(
                                    error = %err,
                                    subscription = %subscription_id,
                                    "failed to deliver subscription event"
                                );
                                return;
                            }
                        }
                        Some(searchnos_db::StreamItem::Eose) => {
                            snapshot_complete = true;
                            let elapsed_ms = duration_to_ms(started_at.elapsed());
                            tracing::info!(
                                filters = %filters_json,
                                hits,
                                elapsed_ms,
                                "search results sent"
                            );
                            if let Err(err) = send_eose(&sender, &subscription_id).await {
                                tracing::warn!(
                                    error = %err,
                                    subscription = %subscription_id,
                                    "failed to deliver EOSE"
                                );
                                break;
                            }
                        }
                        None => {
                            let message = if snapshot_complete {
                                "error: subscription dropped: too slow to receive live events"
                            } else {
                                "error: failed to subscribe: subscription ended before EOSE"
                            };
                            if let Err(send_err) = send_closed(&sender, &subscription_id, message).await {
                                tracing::warn!(
                                    error = %send_err,
                                    subscription = %subscription_id,
                                    "failed to deliver CLOSED"
                                );
                            }
                            break;
                        }
                    }
                }
                result = ephemeral_events.recv(), if snapshot_complete => {
                    match result {
                        Ok(event) if matches_ephemeral_event(&filters, &event) => {
                            if let Err(err) = send_event_json(&sender, &subscription_id, event.to_json()).await {
                                tracing::warn!(error = %err, subscription = %subscription_id, "failed to deliver ephemeral event");
                                return;
                            }
                        }
                        Ok(_) => {}
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            let message = "error: ephemeral event stream lagged";
                            if let Err(err) = send_closed(&sender, &subscription_id, message).await {
                                tracing::warn!(error = %err, subscription = %subscription_id, "failed to deliver CLOSED");
                            }
                            return;
                        }
                        Err(broadcast::error::RecvError::Closed) => return,
                    }
                }
                _ = wait_for_cancel(&mut cancel_rx) => {
                    return;
                }
            }
        }
    })
}

fn is_ephemeral_event_json(event_json: &str) -> bool {
    #[derive(serde::Deserialize)]
    struct EventKind {
        kind: u16,
    }

    serde_json::from_str::<EventKind>(event_json)
        .is_ok_and(|event| KindClass::of(event.kind) == KindClass::Ephemeral)
}

fn normalize_search_text(text: &str) -> String {
    text.nfkc()
        .flat_map(char::to_lowercase)
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn matches_ephemeral_event(filters: &Filters, event: &Event) -> bool {
    let content = normalize_search_text(&event.content);
    filters.iter().any(|filter| {
        filter.matches(event)
            && filter.search.as_ref().is_some_and(|query| {
                normalize_search_text(query)
                    .split_whitespace()
                    .all(|term| content.contains(term))
            })
    })
}

async fn send_event_json(
    sender: &RelaySender,
    subscription_id: &SubscriptionId,
    event_json: String,
) -> anyhow::Result<()> {
    sender.event_json(subscription_id, event_json).await?;
    tokio::task::yield_now().await;
    Ok(())
}

async fn send_eose(sender: &RelaySender, subscription_id: &SubscriptionId) -> anyhow::Result<()> {
    sender.eose(subscription_id.clone()).await
}

async fn send_closed(
    sender: &RelaySender,
    subscription_id: &SubscriptionId,
    message: &str,
) -> anyhow::Result<()> {
    sender.closed(subscription_id.clone(), message).await
}

fn duration_to_ms(duration: Duration) -> u64 {
    duration.as_millis().min(u128::from(u64::MAX)) as u64
}

#[derive(thiserror::Error, Debug)]
pub enum ClientMessageError {
    #[error("{message}")]
    Closed {
        subscription_id: SubscriptionId,
        message: String,
    },
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl ClientMessageError {
    fn closed(subscription_id: SubscriptionId, message: String) -> Self {
        Self::Closed {
            subscription_id,
            message,
        }
    }
}

fn log_close(addr: &ClientAddr, subscription_id: &SubscriptionId) {
    let remote_addr = addr.socket_addr();
    if let Some(header) = addr.forwarded_raw() {
        tracing::debug!(
            remote_ip = %remote_addr.ip(),
            remote_port = remote_addr.port(),
            forwarded = header,
            subscription = %subscription_id,
            "CLOSE received"
        );
    } else {
        tracing::debug!(
            remote_ip = %remote_addr.ip(),
            remote_port = remote_addr.port(),
            subscription = %subscription_id,
            "CLOSE received"
        );
    }
}

fn has_empty_filter_list(filter: &Filter) -> bool {
    filter.ids.as_ref().is_some_and(|ids| ids.is_empty())
        || filter
            .authors
            .as_ref()
            .is_some_and(|authors| authors.is_empty())
        || filter.kinds.as_ref().is_some_and(|kinds| kinds.is_empty())
        || filter.tags.values().any(|values| values.is_empty())
}

fn validate_search_filters(filters: &[Filter]) -> Result<(), String> {
    const SEARCH_FILTER_REQUIRED: &str = "error: search filter is required";

    for filter in filters {
        match filter.search.as_deref() {
            Some(search) if !search.trim().is_empty() => {}
            Some(_) | None => return Err(SEARCH_FILTER_REQUIRED.to_string()),
        }
    }

    Ok(())
}

fn oldest_search_partition_start(now: u64, search_days: NonZeroU64) -> i64 {
    let current_day = now / SECONDS_PER_DAY;
    current_day
        .saturating_sub(search_days.get() - 1)
        .saturating_mul(SECONDS_PER_DAY)
        .try_into()
        .unwrap_or(i64::MAX)
}

fn normalize_search_filters(
    mut filters: Filters,
    search_days: Option<NonZeroU64>,
    now: u64,
) -> Filters {
    let minimum_since = search_days.map(|days| oldest_search_partition_start(now, days));

    for filter in filters.iter_mut() {
        filter.limit = Some(
            filter
                .limit
                .unwrap_or(DEFAULT_SEARCH_LIMIT)
                .min(MAX_SEARCH_LIMIT),
        );
        if let Some(minimum_since) = minimum_since {
            filter.since = Some(
                filter
                    .since
                    .map_or(minimum_since, |since| since.max(minimum_since)),
            );
        }
    }
    filters
}

fn current_unix_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub async fn handle_req(
    state: Arc<AppState>,
    sender: RelaySender,
    subscriptions: &mut SubscriptionManager,
    subscription_id: &SubscriptionId,
    mut filters: Filters,
) -> Result<(), ClientMessageError> {
    let filter_count = filters.len();
    let req_span = tracing::info_span!("req", subscription = %subscription_id, filter_count);

    let subscription_id = subscription_id.clone();
    async move {
        // Join the previous task before reusing its ID, even if the new request is rejected.
        subscriptions.stop(&subscription_id).await;
        let num_ongoing_subscriptions = subscriptions.active.len();
        if num_ongoing_subscriptions >= state.max_subscriptions {
            return Err(ClientMessageError::closed(
                subscription_id.clone(),
                format!(
                    "error: too many ongoing subscriptions: {}",
                    num_ongoing_subscriptions
                ),
            ));
        }

        if filters.len() > state.max_filters {
            return Err(ClientMessageError::closed(
                subscription_id.clone(),
                format!("error: too many filters: {}", filters.len()),
            ));
        }

        filters.retain(|filter| !has_empty_filter_list(filter));
        if let Err(message) = validate_search_filters(&filters) {
            return Err(ClientMessageError::closed(subscription_id.clone(), message));
        }

        let filters =
            normalize_search_filters(filters, state.search_days, current_unix_timestamp());
        let (cancel, cancel_rx) = watch::channel(false);
        let task =
            spawn_subscription_task(state, sender, subscription_id.clone(), filters, cancel_rx);
        let handle = SubscriptionHandle { cancel, task };
        subscriptions.active.insert(subscription_id, handle);

        Ok(())
    }
    .instrument(req_span)
    .await
}

pub async fn handle_close(
    subscriptions: &mut SubscriptionManager,
    addr: ClientAddr,
    subscription_id: &SubscriptionId,
) {
    log_close(&addr, subscription_id);
    subscriptions.stop(subscription_id).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn search_filter(search: &str) -> Filter {
        Filter {
            search: Some(search.to_owned()),
            ..Filter::default()
        }
    }

    #[test]
    fn validate_search_filters_accepts_non_empty_search() {
        let filters = vec![search_filter("nostr")];

        assert!(validate_search_filters(&filters).is_ok());
    }

    #[test]
    fn validate_search_filters_rejects_missing_search() {
        let filters = vec![Filter::default()];
        let err = validate_search_filters(&filters).unwrap_err();

        assert_eq!(err, "error: search filter is required");
    }

    #[test]
    fn validate_search_filters_rejects_empty_search() {
        let filters = vec![search_filter("   ")];
        let err = validate_search_filters(&filters).unwrap_err();

        assert_eq!(err, "error: search filter is required");
    }

    #[test]
    fn normalize_search_filters_limits_search_to_recent_utc_days() {
        let now = 1_000 * SECONDS_PER_DAY + 12_345;
        let search_days = NonZeroU64::new(365);
        let cutoff = ((1_000 - 364) * SECONDS_PER_DAY) as i64;
        let since = |since| Filter {
            since: Some(since),
            ..search_filter("query")
        };
        let filters = Filters::from(vec![
            search_filter("unset"),
            since(cutoff - 1),
            since(cutoff + 1),
        ]);

        let normalized = normalize_search_filters(filters, search_days, now);

        assert_eq!(normalized[0].since, Some(cutoff));
        assert_eq!(normalized[1].since, Some(cutoff));
        assert_eq!(normalized[2].since, Some(cutoff + 1));
    }

    #[test]
    fn normalize_search_filters_does_not_add_since_without_search_days() {
        let filters = Filters::from(search_filter("nostr"));

        let normalized = normalize_search_filters(filters, None, 0);

        assert_eq!(normalized[0].since, None);
    }
}
