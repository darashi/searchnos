use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use nostr_sdk::prelude::{FinalizeEvent, Kind};
use searchnos::db_adapter::insert_event_json;
use searchnos::search::handlers::{DEFAULT_SEARCH_LIMIT, MAX_SEARCH_LIMIT};

use super::{SERVER_TEST_SLOTS, TestServer, test_common};
use crate::init_tracing;

fn read_http_response(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
) -> std::io::Result<String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))?;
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

#[tokio::test]
async fn smoke_test() {
    let _slot = SERVER_TEST_SLOTS.acquire().await.unwrap();
    init_tracing();

    let Some(server) = TestServer::start(test_common(), false).await else {
        return;
    };
    let port = server.addr.port();

    tokio::task::spawn_blocking(move || check_relay_information(port))
        .await
        .unwrap();

    let client = nostr_sdk::prelude::Client::new();
    client
        .add_relay(format!("ws://localhost:{}", port))
        .await
        .unwrap();
    client.connect().await;

    let filter = nostr_sdk::prelude::Filter::new().search("nostr").limit(0);
    let res = client
        .fetch_events(filter)
        .timeout(Duration::from_secs(5))
        .await;
    assert!(res.is_ok());

    server.stop().await;
}

#[tokio::test]
async fn health_check_endpoint_returns_ok() {
    let _slot = SERVER_TEST_SLOTS.acquire().await.unwrap();
    init_tracing();

    let common = test_common();
    let keys = nostr_sdk::prelude::Keys::generate();
    let event = nostr_sdk::prelude::EventBuilder::new(Kind::TextNote, "fresh event")
        .custom_created_at(nostr_sdk::prelude::Timestamp::now())
        .finalize(&keys)
        .unwrap();
    {
        let db = common.open_db().unwrap();
        insert_event_json(&db, &event.as_json()).unwrap();
    }
    let Some(server) = TestServer::start(common, false).await else {
        return;
    };
    let port = server.addr.port();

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

    server.stop().await;
}
