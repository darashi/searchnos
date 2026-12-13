use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use nostrwire::relay::{self, Received, information_response, is_information_request};
use searchnos::app_state::AppState;
use searchnos::client_addr::ClientAddr;
use searchnos_db::SearchnosDB;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

fn header_value<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(header, _)| header.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

fn route_path(path: &str) -> &str {
    path.split_once('?').map_or(path, |(path, _)| path)
}

pub(super) struct Upgrade {
    pub(super) addr: ClientAddr,
    pub(super) encoder: relay::Encoder,
    /// Bytes the client sent after the upgrade request in the same read.
    pub(super) rest: Vec<u8>,
}

/// Answer plain HTTP requests until the client upgrades to a WebSocket on `/`.
pub(super) async fn handshake(
    state: &AppState,
    socket_addr: SocketAddr,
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
                    let forwarded = state
                        .respect_forwarded_headers
                        .then(|| header_value(&headers, "forwarded"))
                        .flatten();
                    return Some(Upgrade {
                        addr: ClientAddr::from_headers(socket_addr, forwarded),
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

#[cfg(test)]
mod tests {
    use nostr_sdk::prelude::{FinalizeEvent, Kind};
    use searchnos::db_adapter::insert_event_json;

    use super::*;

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
}
