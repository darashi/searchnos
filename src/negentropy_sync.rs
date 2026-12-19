use std::collections::HashSet;
use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ndb::{NdbNote, NdbNoteBuf};
use negentropy::{Id, Negentropy, NegentropyStorageVector};
use nostrwire::{
    ClientMessage, Event, Filter, KindClass, NegentropyMessage, RelayMessage, SubscriptionId,
};
use searchnos_db::{InsertOptions, SearchnosDB, SearchnosDBError};
use tracing::{info, warn};

use crate::index::authors::AuthorFilter;
use crate::relay_client::{ConnectionLost, RelayClient};

const NEGENTROPY_FRAME_SIZE_LIMIT: u64 = 60_000;
const FETCH_BATCH_SIZE: usize = 100;
const RELAY_RESPONSE_TIMEOUT: Duration = Duration::from_secs(60);
const FETCH_PROGRESS_INTERVAL: Duration = Duration::from_secs(30);
static SUBSCRIPTION_COUNTER: AtomicU64 = AtomicU64::new(0);

type LocalNegentropyItem = (u64, [u8; 32]);

#[derive(Clone, Copy)]
struct UnixDayRange {
    since: u64,
    until: u64,
}

/// Reconcile each day with each relay. Blocks the calling thread until done.
pub fn reconcile_unix_days(
    db: Arc<SearchnosDB>,
    relays: &[String],
    unix_days: &[u64],
    kinds: &[u16],
    authors: &AuthorFilter,
) -> Result<(), Box<dyn Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        for relay in relays {
            reconcile_relay(db.clone(), relay, unix_days, kinds, authors).await;
        }
    });
    Ok(())
}

async fn reconcile_relay(
    db: Arc<SearchnosDB>,
    relay: &str,
    unix_days: &[u64],
    kinds: &[u16],
    authors: &AuthorFilter,
) {
    let mut connection = RelayConnection::new(relay);
    for unix_day in unix_days {
        match reconcile_unix_day(db.clone(), &mut connection, *unix_day, kinds, authors).await {
            Ok(stats) => {
                info!(
                    %relay,
                    unix_day,
                    local = stats.local,
                    have = stats.have,
                    missing = stats.missing,
                    stored = stats.stored,
                    invalid = stats.invalid,
                    filtered = stats.filtered,
                    "reconciled day with negentropy"
                );
            }
            Err(err) => {
                warn!(%relay, unix_day, %err, "failed to reconcile day with negentropy");
            }
        }
    }
}

struct RelayConnection<'a> {
    relay: &'a str,
    socket: Option<RelayClient>,
}

impl<'a> RelayConnection<'a> {
    fn new(relay: &'a str) -> Self {
        Self {
            relay,
            socket: None,
        }
    }

    async fn socket(&mut self) -> Result<&mut RelayClient, Box<dyn Error>> {
        if self.socket.is_none() {
            self.connect().await?;
        }
        Ok(self.socket.as_mut().expect("socket should be connected"))
    }

    async fn reconnect(&mut self) -> Result<(), Box<dyn Error>> {
        self.socket = None;
        info!(relay = %self.relay, "reconnecting to relay for negentropy reconcile");
        self.connect().await
    }

    async fn connect(&mut self) -> Result<(), Box<dyn Error>> {
        self.socket = Some(RelayClient::connect(self.relay).await?);
        info!(relay = %self.relay, "connected to relay for negentropy reconcile");
        Ok(())
    }
}

#[derive(Default)]
struct ReconcileStats {
    local: usize,
    have: usize,
    missing: usize,
    stored: usize,
    invalid: usize,
    filtered: usize,
}

async fn reconcile_unix_day(
    db: Arc<SearchnosDB>,
    connection: &mut RelayConnection<'_>,
    unix_day: u64,
    kinds: &[u16],
    authors: &AuthorFilter,
) -> Result<ReconcileStats, Box<dyn Error>> {
    loop {
        match reconcile_unix_day_once(db.clone(), connection, unix_day, kinds, authors).await {
            Ok(stats) => return Ok(stats),
            Err(err) if is_connection_lost(err.as_ref()) => {
                warn!(
                    relay = %connection.relay,
                    unix_day,
                    %err,
                    "relay connection lost during negentropy reconcile"
                );
                connection.reconnect().await?;
            }
            Err(err) => return Err(err),
        }
    }
}

async fn reconcile_unix_day_once(
    db: Arc<SearchnosDB>,
    connection: &mut RelayConnection<'_>,
    unix_day: u64,
    kinds: &[u16],
    authors: &AuthorFilter,
) -> Result<ReconcileStats, Box<dyn Error>> {
    let relay = connection.relay;
    let since = unix_day
        .checked_mul(86_400)
        .ok_or("unix day is out of range")?;
    let until = since
        .checked_add(86_399)
        .ok_or("unix day is out of range")?;
    let range = UnixDayRange { since, until };
    let local_items = local_negentropy_items(db.as_ref(), range, kinds)?;
    let mut negentropy_storage = NegentropyStorageVector::with_capacity(local_items.len());
    for (created_at, id) in &local_items {
        negentropy_storage.insert(*created_at, Id::from_byte_array(*id))?;
    }
    negentropy_storage.seal()?;

    let mut negentropy = Negentropy::borrowed(&negentropy_storage, NEGENTROPY_FRAME_SIZE_LIMIT)?;
    let initial_message = negentropy.initiate()?;
    let (need_ids, have) = reconcile_missing_ids(
        connection.socket().await?,
        unix_day,
        range,
        kinds,
        initial_message,
        &mut negentropy,
    )
    .await?;
    let missing = need_ids.len();
    let mut seen_ids: HashSet<[u8; 32]> = local_items.iter().map(|(_, id)| *id).collect();
    let mut stats = ReconcileStats {
        local: seen_ids.len(),
        have,
        missing,
        ..ReconcileStats::default()
    };

    if !need_ids.is_empty() {
        info!(
            %relay,
            unix_day,
            missing_total = need_ids.len(),
            batch_size = FETCH_BATCH_SIZE,
            batches = need_ids.len().div_ceil(FETCH_BATCH_SIZE),
            "fetching missing events after negentropy reconcile"
        );
    }

    let filter = event_filter(range, kinds);
    let total_batches = need_ids.len().div_ceil(FETCH_BATCH_SIZE);
    let mut last_progress_log = Instant::now();
    for (batch_index, chunk) in need_ids.chunks(FETCH_BATCH_SIZE).enumerate() {
        let events = fetch_events_by_ids(connection.socket().await?, chunk).await?;
        let fetched = events.len();
        store_fetched_events(&db, events, &filter, authors, &mut seen_ids, &mut stats)?;
        let is_last_batch = batch_index + 1 == total_batches;
        if is_last_batch || last_progress_log.elapsed() >= FETCH_PROGRESS_INTERVAL {
            info!(
                %relay,
                unix_day,
                batch = batch_index + 1,
                batches = total_batches,
                requested = chunk.len(),
                fetched,
                stored_total = stats.stored,
                invalid_total = stats.invalid,
                "fetching missing events after negentropy reconcile"
            );
            last_progress_log = Instant::now();
        }
    }

    Ok(stats)
}

fn store_fetched_events(
    db: &SearchnosDB,
    events: Vec<Arc<Event>>,
    filter: &Filter,
    authors: &AuthorFilter,
    seen_ids: &mut HashSet<[u8; 32]>,
    stats: &mut ReconcileStats,
) -> Result<(), Box<dyn Error>> {
    for event in events {
        if KindClass::of(event.kind) == KindClass::Ephemeral || !filter.matches(&event) {
            stats.invalid += 1;
            continue;
        }
        if !authors.allows(&event) {
            stats.filtered += 1;
            continue;
        }
        if seen_ids.contains(&event.id) {
            continue;
        }
        let options = InsertOptions {
            notify_subscribers: false,
        };
        match db.insert_event_json(&event.to_json(), options) {
            Ok(()) => {
                seen_ids.insert(event.id);
                stats.stored += 1;
            }
            Err(
                SearchnosDBError::InvalidSignature(_)
                | SearchnosDBError::ParseEvent(_)
                | SearchnosDBError::EncodeEvent(_),
            ) => {
                stats.invalid += 1;
            }
            Err(err) => return Err(err.into()),
        }
    }
    Ok(())
}

fn is_connection_lost(error: &(dyn Error + 'static)) -> bool {
    error.downcast_ref::<ConnectionLost>().is_some()
}

fn local_negentropy_items(
    db: &SearchnosDB,
    range: UnixDayRange,
    kinds: &[u16],
) -> Result<Vec<LocalNegentropyItem>, Box<dyn Error>> {
    let filters_json = nostrwire::Filters::from(event_filter(range, kinds)).to_json();
    let mut items = Vec::new();
    db.stream_query(&filters_json, |event_json| {
        let Ok(note) = NdbNoteBuf::from_json(&event_json) else {
            return true;
        };
        let Ok(event) = NdbNote::from_bytes(note.as_bytes()) else {
            return true;
        };
        items.push((event.created_at(), *event.id()));
        true
    })?;
    items.sort_unstable();
    items.dedup_by_key(|(_, id)| *id);
    Ok(items)
}

async fn reconcile_missing_ids(
    client: &mut RelayClient,
    unix_day: u64,
    range: UnixDayRange,
    kinds: &[u16],
    initial_message: Vec<u8>,
    negentropy: &mut Negentropy<'_, NegentropyStorageVector>,
) -> Result<(Vec<[u8; 32]>, usize), Box<dyn Error>> {
    let subscription = SubscriptionId::new(format!(
        "searchnos-negentropy-{unix_day}-{}",
        unique_suffix()
    ))?;
    client
        .send(&ClientMessage::NegOpen {
            subscription: subscription.clone(),
            filter: event_filter(range, kinds),
            message: NegentropyMessage::try_from(initial_message)?,
        })
        .await?;
    let relay = client.url().to_owned();
    let mut need_ids = Vec::new();
    let mut seen_need_ids = HashSet::new();
    let mut have_total = 0_usize;
    let mut round = 0_u64;
    let mut response_deadline = Instant::now() + RELAY_RESPONSE_TIMEOUT;

    loop {
        match recv(client, response_deadline, "negentropy response").await? {
            RelayMessage::NegMsg {
                subscription: id,
                message,
            } if id == subscription => {
                round += 1;
                let mut have = Vec::new();
                let mut need = Vec::new();
                let response =
                    negentropy.reconcile_with_ids(message.as_bytes(), &mut have, &mut need)?;
                let round_have = have.len();
                let round_need = need.len();
                have_total += round_have;
                for id in need {
                    let id = *id.as_bytes();
                    if seen_need_ids.insert(id) {
                        need_ids.push(id);
                    }
                }
                info!(
                    %relay,
                    unix_day,
                    round,
                    round_have,
                    round_need,
                    have_total,
                    missing_total = need_ids.len(),
                    "negentropy round"
                );
                if let Some(response) = response {
                    client
                        .send(&ClientMessage::NegMsg {
                            subscription: subscription.clone(),
                            message: NegentropyMessage::try_from(response)?,
                        })
                        .await?;
                    response_deadline = Instant::now() + RELAY_RESPONSE_TIMEOUT;
                } else {
                    client
                        .send(&ClientMessage::NegClose(subscription.clone()))
                        .await?;
                    return Ok((need_ids, have_total));
                }
            }
            RelayMessage::NegErr {
                subscription: id,
                message,
                ..
            } if id == subscription => {
                return Err(format!("relay returned NEG-ERR: {message}").into());
            }
            RelayMessage::Closed {
                subscription: id,
                message,
                ..
            } if id == subscription => {
                return Err(format!("negentropy subscription closed: {message}").into());
            }
            _ => {}
        }
    }
}

async fn fetch_events_by_ids(
    client: &mut RelayClient,
    ids: &[[u8; 32]],
) -> Result<Vec<Arc<Event>>, Box<dyn Error>> {
    let subscription = SubscriptionId::new(format!("searchnos-fetch-{}", unique_suffix()))?;
    let filter = Filter {
        ids: Some(ids.iter().copied().collect()),
        ..Filter::default()
    };
    client
        .send(&ClientMessage::req(subscription.clone(), filter.clone()))
        .await?;

    let mut events = Vec::new();
    let response_deadline = Instant::now() + RELAY_RESPONSE_TIMEOUT;
    loop {
        match recv(client, response_deadline, "fetch EOSE response").await? {
            RelayMessage::Event {
                subscription: id,
                event,
            } if id == subscription && filter.matches(&event) => events.push(event),
            RelayMessage::Eose {
                subscription: id, ..
            } if id == subscription => {
                client.send(&ClientMessage::close(subscription)).await?;
                return Ok(events);
            }
            RelayMessage::Closed {
                subscription: id,
                message,
                ..
            } if id == subscription => {
                let relay = client.url();
                return Err(format!("relay={relay} fetch subscription closed: {message}").into());
            }
            _ => {}
        }
    }
}

/// The next relay message, or an error once the deadline passes.
async fn recv(
    client: &mut RelayClient,
    deadline: Instant,
    context: &str,
) -> Result<RelayMessage, Box<dyn Error>> {
    match tokio::time::timeout_at(deadline.into(), client.recv()).await {
        Ok(message) => Ok(message?),
        Err(_) => Err(format!(
            "{context} timed out after {}s",
            RELAY_RESPONSE_TIMEOUT.as_secs()
        )
        .into()),
    }
}

fn event_filter(range: UnixDayRange, kinds: &[u16]) -> Filter {
    Filter {
        since: Some(range.since as i64),
        until: Some(range.until as i64),
        kinds: (!kinds.is_empty()).then(|| kinds.iter().copied().collect()),
        ..Filter::default()
    }
}

fn unique_suffix() -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis())
        .unwrap_or(0);
    let counter = SUBSCRIPTION_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{millis}-{counter}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fetch_only_returns_requested_event_ids() {
        let note = crate::test_event(1, "requested");
        let relay = crate::relay_client::tests::fake_relay(
            true,
            vec![crate::test_event(1, "other"), note.clone()],
        )
        .await;
        let mut client = RelayClient::connect(&relay).await.unwrap();
        let fetched = fetch_events_by_ids(&mut client, &[note.id]).await.unwrap();
        assert_eq!(fetched, vec![Arc::new(note)]);
    }

    #[test]
    fn backfill_does_not_index_filtered_authors() {
        let path =
            std::env::temp_dir().join(format!("searchnos-sync-{}", getrandom::u64().unwrap()));
        let db = crate::db_adapter::open_db(path.to_str().unwrap()).unwrap();
        let inside = crate::test_event(1, "inside");
        let outside = crate::test_event(1, "outside");
        let filter = crate::index::authors::filter_for(inside.pubkey);
        let mut stats = ReconcileStats::default();
        let mut seen = HashSet::new();
        store_fetched_events(
            &db,
            vec![Arc::new(outside), Arc::new(inside.clone())],
            &Filter::default(),
            &filter,
            &mut seen,
            &mut stats,
        )
        .unwrap();
        assert_eq!(stats.filtered, 1);
        assert_eq!(stats.invalid, 0);
        assert_eq!(seen, HashSet::from([inside.id]));
        assert_eq!(db.database_stats().unwrap().events, 1);
        drop(db);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn invalid_signature_does_not_block_valid_events_in_the_same_batch() {
        let path =
            std::env::temp_dir().join(format!("searchnos-sync-{}", getrandom::u64().unwrap()));
        let db = crate::db_adapter::open_db(path.to_str().unwrap()).unwrap();
        let first = crate::test_event(1, "first");
        let second = crate::test_event(1, "second");
        let mut invalid = first.clone();
        invalid.sig = [0; 64];
        let events = vec![
            Arc::new(invalid),
            Arc::new(second.clone()),
            Arc::new(first.clone()),
            Arc::new(first.clone()),
        ];
        let mut stats = ReconcileStats::default();
        let mut seen = HashSet::new();
        let range = UnixDayRange {
            since: 0,
            until: i64::MAX as u64,
        };

        store_fetched_events(
            &db,
            events,
            &event_filter(range, &[1]),
            &AuthorFilter::default(),
            &mut seen,
            &mut stats,
        )
        .unwrap();

        assert_eq!(stats.invalid, 1);
        assert_eq!(stats.stored, 2);
        assert_eq!(seen, HashSet::from([first.id, second.id]));
        assert_eq!(db.database_stats().unwrap().events, 2);
        drop(db);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn event_filter_includes_kinds_when_configured() {
        let filter = event_filter(
            UnixDayRange {
                since: 100,
                until: 199,
            },
            &[1, 30023],
        );

        assert_eq!(
            filter.to_json(),
            r#"{"kinds":[1,30023],"since":100,"until":199}"#
        );
    }

    #[test]
    fn event_filter_omits_empty_kinds() {
        let filter = event_filter(
            UnixDayRange {
                since: 100,
                until: 199,
            },
            &[],
        );

        assert_eq!(filter.to_json(), r#"{"since":100,"until":199}"#);
    }

    #[test]
    fn event_filter_matches_configured_kinds_and_day() {
        let note = crate::test_event(1, "note");
        let timestamp = note.created_at as u64;
        let range = UnixDayRange {
            since: timestamp,
            until: timestamp,
        };
        assert!(event_filter(range, &[1]).matches(&note));
        assert!(!event_filter(range, &[0]).matches(&note));
        assert!(event_filter(range, &[]).matches(&note));
        let later = UnixDayRange {
            since: timestamp + 1,
            until: timestamp + 2,
        };
        assert!(!event_filter(later, &[1]).matches(&note));
    }

    #[test]
    fn connection_lost_matches_websocket_disconnects() {
        let error: Box<dyn Error> = Box::new(ConnectionLost::new("end of stream"));
        assert!(is_connection_lost(error.as_ref()));
    }

    #[test]
    fn connection_lost_does_not_match_subscription_closed() {
        let error: Box<dyn Error> = "negentropy subscription closed: unsupported".into();
        assert!(!is_connection_lost(error.as_ref()));
    }
}
