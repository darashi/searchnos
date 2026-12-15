use crate::cli::CommonArgs;
use crate::cmd::serve::app;
use crate::cmd::serve::tests::{SERVER_TEST_SLOTS, default_serve_args, test_common};
use tokio::io::AsyncWriteExt;

use super::*;

async fn test_socket() -> (
    CommonArgs,
    Arc<AppState>,
    tokio::io::DuplexStream,
    JoinHandle<()>,
) {
    let common = test_common();
    let state = app(&common, &default_serve_args(0)).await.unwrap();
    let (client, server) = tokio::io::duplex(64);
    let (reader, writer) = tokio::io::split(server);
    let addr = "127.0.0.1:1".parse().unwrap();
    let task = tokio::spawn(handle_socket(reader, writer, addr, state.clone()));
    (common, state, client, task)
}

#[tokio::test(start_paused = true)]
async fn partial_headers_do_not_extend_the_handshake_deadline() {
    let _slot = SERVER_TEST_SLOTS.acquire().await.unwrap();
    let (common, state, mut client, task) = test_socket().await;
    client.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();
    tokio::task::yield_now().await;
    tokio::time::advance(HANDSHAKE_TIMEOUT / 2).await;
    client.write_all(b"Host: localhost\r\n").await.unwrap();
    timeout(HANDSHAKE_TIMEOUT / 2 + Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(client.read(&mut [0; 1]).await.unwrap(), 0);
    assert_eq!(state.active_connections.load(Ordering::SeqCst), 0);
    std::fs::remove_dir_all(common.db_path).unwrap();
}

#[tokio::test(start_paused = true)]
async fn stalled_writer_releases_connection_and_subscriptions() {
    use nostrwire::client::{Connection, Received};

    let _slot = SERVER_TEST_SLOTS.acquire().await.unwrap();

    let (common, state, mut client, task) = test_socket().await;
    let mut connection = Connection::new("ws://localhost/", [0; 32]).unwrap();
    client.write_all(&connection.request()).await.unwrap();
    let mut encoder = loop {
        let mut buf = [0; 128];
        let n = client.read(&mut buf).await.unwrap();
        assert!(n > 0);
        if let Some(Received::Opened { encoder, .. }) = connection.receive(&mut &buf[..n]) {
            break encoder;
        }
    };
    client
        .write_all(&encoder.text(r#"["REQ","live",{"search":"test"}]"#))
        .await
        .unwrap();
    // The Pong cannot fit into the 64-byte socket while the client stops reading.
    client
        .write_all(&encoder.ping(&[0; 100]).unwrap())
        .await
        .unwrap();
    tokio::task::yield_now().await;
    assert_eq!(state.active_connections.load(Ordering::SeqCst), 1);
    assert_eq!(state.writer.ephemeral_events.receiver_count(), 1);
    let start = tokio::time::Instant::now();
    timeout(Duration::from_secs(31), task)
        .await
        .unwrap()
        .unwrap();
    assert!(start.elapsed() >= Duration::from_secs(30));
    assert_eq!(state.active_connections.load(Ordering::SeqCst), 0);
    assert_eq!(state.writer.ephemeral_events.receiver_count(), 0);
    std::fs::remove_dir_all(common.db_path).unwrap();
}

// Exercise the WebSocket parser and the subscription limit without a TCP listener.
async fn check_subscription_replies(requests: &[(&str, &str, usize)]) {
    let _slot = SERVER_TEST_SLOTS.acquire().await.unwrap();
    let common = test_common();
    let mut args = default_serve_args(0);
    args.max_subscriptions = 1;
    args.max_filters = 2;
    let (mut relay, encoder) = relay::Connection::upgraded();
    let (mut client, mut client_encoder) = nostrwire::client::Connection::upgraded([0; 32]);
    let (mut reader, writer) = tokio::io::duplex(4096);
    let (sender, _writer) = RelaySender::spawn(writer, encoder);
    let mut session = Session {
        state: app(&common, &args).await.unwrap(),
        sender,
        subscriptions: SubscriptionManager::new(),
        addr: ClientAddr::new("127.0.0.1:1".parse().unwrap(), None),
    };
    for &(request, expected, receivers) in requests {
        assert!(
            session
                .receive(&mut relay, &client_encoder.text(request))
                .await
        );
        let mut buffer = [0; 4096];
        let n = tokio::time::timeout(Duration::from_secs(2), reader.read(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        let mut input = &buffer[..n];
        let Some(nostrwire::client::Received::Message { text, .. }) = client.receive(&mut input)
        else {
            panic!("missing reply to {request}");
        };
        let reply: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(reply[0], expected, "{request} returned {text}");
        let request: serde_json::Value = serde_json::from_str(request).unwrap();
        assert_eq!(reply[1], request[1]);
        assert_eq!(
            session.state.writer.ephemeral_events.receiver_count(),
            receivers,
            "{request}"
        );
        assert!(input.is_empty());
    }
    session.subscriptions.close_all(session.addr.clone()).await;
    std::fs::remove_dir_all(&common.db_path).unwrap();
}

#[tokio::test]
async fn rejected_replacement_stops_the_previous_subscription() {
    let subscribe = (r#"["REQ","a",{"search":"hello","limit":0}]"#, "EOSE", 1);
    let next = (r#"["REQ","b",{"search":"other"}]"#, "EOSE", 1);
    for rejected in [
        r#"["REQ","a",{}]"#,
        r#"["REQ","a",{"search":"x"},{"search":"y"},{"search":"z"}]"#,
        r#"["REQ","a",{"kinds":"invalid"}]"#,
        r#"["REQ","a",{"search":"x","search":"y"}]"#,
    ] {
        check_subscription_replies(&[subscribe, (rejected, "CLOSED", 0), next]).await;
    }
}

#[tokio::test]
async fn rejected_count_keeps_the_subscription_with_its_id() {
    let subscribe = (r#"["REQ","a",{"search":"hello","limit":0}]"#, "EOSE", 1);
    // The subscription limit is 1, so b is refused while a still runs.
    let next = (r#"["REQ","b",{"search":"other"}]"#, "CLOSED", 1);
    for rejected in [
        r#"["COUNT","a",{"kinds":"invalid"}]"#,
        r#"["COUNT","a",{"search":"x","search":"y"}]"#,
    ] {
        check_subscription_replies(&[subscribe, (rejected, "CLOSED", 1), next]).await;
    }
}

#[tokio::test]
async fn finished_subscriptions_release_their_slots() {
    check_subscription_replies(&[
        (
            r#"["REQ","bad",{"search":"hello","unknown":1}]"#,
            "CLOSED",
            0,
        ),
        (r#"["REQ","empty",{"kinds":[]}]"#, "EOSE", 0),
        (r#"["REQ","a",{"search":"hello","limit":0}]"#, "EOSE", 1),
        (r#"["REQ","a",{"search":"world"}]"#, "EOSE", 1),
        (r#"["REQ","b",{"search":"other"}]"#, "CLOSED", 1),
    ])
    .await;
}

#[tokio::test]
async fn only_subscribe_to_ephemeral_events_when_a_filter_can_match_them() {
    check_subscription_replies(&[
        (r#"["REQ","a",{"search":"hello","kinds":[1]}]"#, "EOSE", 0),
        (
            r#"["REQ","a",{"search":"hello","kinds":[1,20000]}]"#,
            "EOSE",
            1,
        ),
        (
            r#"["REQ","a",{"search":"hello","kinds":[30023]}]"#,
            "EOSE",
            0,
        ),
        (
            r#"["REQ","a",{"search":"a","kinds":[1]},{"search":"b","kinds":[29999]}]"#,
            "EOSE",
            1,
        ),
        (r#"["REQ","a",{"search":"hello"}]"#, "EOSE", 1),
    ])
    .await;
}
