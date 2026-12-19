use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

use nostr_sdk::prelude::{FinalizeEvent, Kind};

use super::{SERVER_TEST_SLOTS, TestServer, test_common};

#[tokio::test]
async fn event_messages_are_rejected_by_default() {
    check_event_submission(false).await;
}

#[tokio::test]
async fn event_messages_are_accepted_when_enabled() {
    check_event_submission(true).await;
}

#[tokio::test]
async fn filtered_client_submissions_receive_an_explicit_result() {
    use nostr_sdk::prelude::{EventBuilder, Keys};

    let _slot = SERVER_TEST_SLOTS.acquire().await.unwrap();
    let common = test_common();
    let mut args = super::default_serve_args(0);
    let root = Keys::generate().public_key().to_hex();
    let friend = Keys::generate();
    let mut graph = nostr_social_graph::SocialGraph::new(&root);
    graph
        .add_positive_relation(&root, &friend.public_key().to_hex(), 1)
        .unwrap();
    let snapshot = std::path::Path::new(&common.db_path).with_extension("bin");
    std::fs::write(&snapshot, graph.to_binary().unwrap()).unwrap();
    args.social_graph = Some(snapshot.clone());
    args.graph_root = Some(root.parse().unwrap());
    args.allow_client_events = true;
    let server = TestServer::start_with_args(common, args).await;
    std::fs::remove_file(snapshot).unwrap();
    let Some(server) = server else { return };
    let addr = server.addr;
    tokio::task::spawn_blocking(move || {
        let (mut socket, _) = tungstenite::connect(format!("ws://{addr}")).unwrap();
        for (keys, accepted) in [(Keys::generate(), false), (friend, true)] {
            let note = EventBuilder::new(Kind::TextNote, "hello")
                .finalize(&keys)
                .unwrap();
            let request = serde_json::json!(["EVENT", note]);
            socket
                .send(tungstenite::Message::Text(request.to_string().into()))
                .unwrap();
            let response: serde_json::Value =
                serde_json::from_str(&socket.read().unwrap().to_string()).unwrap();
            assert_eq!(response[0], "OK");
            assert_eq!(response[1], note.id.to_hex());
            assert_eq!(response[2], accepted);
            if !accepted {
                assert!(response[3].as_str().unwrap().starts_with("blocked:"));
            }
        }
    })
    .await
    .unwrap();
    server.stop().await;
}

async fn check_event_submission(allow_client_events: bool) {
    let _slot = SERVER_TEST_SLOTS.acquire().await.unwrap();
    let Some(server) = TestServer::start(test_common(), allow_client_events).await else {
        return;
    };
    let addr = server.addr;

    tokio::task::spawn_blocking(move || {
        let (mut socket, _) = tungstenite::connect(format!("ws://{addr}")).unwrap();
        let keys = nostr_sdk::prelude::Keys::generate();
        let event = nostr_sdk::prelude::EventBuilder::new(Kind::TextNote, "hello")
            .finalize(&keys)
            .unwrap();
        let mut submit = |event_json: serde_json::Value| -> serde_json::Value {
            socket
                .send(tungstenite::Message::Text(
                    serde_json::json!(["EVENT", event_json]).to_string().into(),
                ))
                .unwrap();
            serde_json::from_str(&socket.read().unwrap().to_string()).unwrap()
        };
        let expected_message = if allow_client_events {
            ""
        } else {
            "blocked: writes disabled"
        };
        assert_eq!(
            submit(serde_json::to_value(&event).unwrap()),
            serde_json::json!(["OK", event.id, allow_client_events, expected_message])
        );

        if allow_client_events {
            let mut invalid_event = serde_json::to_value(&event).unwrap();
            invalid_event["content"] = serde_json::json!("modified");
            let response = submit(invalid_event);
            assert_eq!(response[0], "OK");
            assert_eq!(response[1], event.id.to_hex());
            assert_eq!(response[2], false);
            assert!(response[3].as_str().unwrap().starts_with("invalid:"));

            for field in ["ids", "authors", "kinds", "#t"] {
                let mut filter = serde_json::json!({"search": "hello"});
                filter[field] = serde_json::json!([]);
                socket
                    .send(tungstenite::Message::Text(
                        serde_json::json!(["REQ", "empty", filter])
                            .to_string()
                            .into(),
                    ))
                    .unwrap();
                let response: serde_json::Value =
                    serde_json::from_str(&socket.read().unwrap().to_string()).unwrap();
                assert_eq!(response, serde_json::json!(["EOSE", "empty"]));
            }

            socket
                .send(tungstenite::Message::Text(
                    serde_json::json!([
                        "REQ",
                        "test",
                        {"kinds": []},
                        {"ids": [event.id], "search": "hello"}
                    ])
                    .to_string()
                    .into(),
                ))
                .unwrap();
            let response: serde_json::Value =
                serde_json::from_str(&socket.read().unwrap().to_string()).unwrap();
            assert_eq!(response, serde_json::json!(["EVENT", "test", event]));
            let eose: serde_json::Value =
                serde_json::from_str(&socket.read().unwrap().to_string()).unwrap();
            assert_eq!(eose, serde_json::json!(["EOSE", "test"]));
            check_ephemeral_delivery(addr, &mut socket, &keys);
        }
    })
    .await
    .unwrap();

    server.stop().await;
}

fn check_ephemeral_delivery(
    addr: SocketAddr,
    publisher: &mut tungstenite::WebSocket<
        tungstenite::stream::MaybeTlsStream<std::net::TcpStream>,
    >,
    keys: &nostr_sdk::prelude::Keys,
) {
    let (mut subscriber, _) = tungstenite::connect(format!("ws://{addr}")).unwrap();
    if let tungstenite::stream::MaybeTlsStream::Plain(stream) = subscriber.get_ref() {
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
    }
    let send = |socket: &mut tungstenite::WebSocket<_>, message: serde_json::Value| {
        socket
            .send(tungstenite::Message::Text(message.to_string().into()))
            .unwrap();
    };
    let read = |socket: &mut tungstenite::WebSocket<_>| {
        serde_json::from_str::<serde_json::Value>(&socket.read().unwrap().to_string()).unwrap()
    };

    send(
        &mut subscriber,
        serde_json::json!(["REQ", "live", {"kinds": [20000], "search": "WORLD hello", "limit": 0}]),
    );
    assert_eq!(read(&mut subscriber), serde_json::json!(["EOSE", "live"]));

    let kind = Kind::from(20000);
    let non_matching = nostr_sdk::prelude::EventBuilder::new(kind, "hello")
        .finalize(keys)
        .unwrap();
    let matching = nostr_sdk::prelude::EventBuilder::new(kind, "ＨＥＬＬＯ world")
        .finalize(keys)
        .unwrap();
    for event in [&non_matching, &matching] {
        send(publisher, serde_json::json!(["EVENT", event]));
        assert_eq!(
            read(publisher),
            serde_json::json!(["OK", event.id, true, ""])
        );
    }
    assert_eq!(
        read(&mut subscriber),
        serde_json::json!(["EVENT", "live", matching])
    );

    send(
        &mut subscriber,
        serde_json::json!(["REQ", "snapshot", {"kinds": [20000], "search": "hello"}]),
    );
    assert_eq!(
        read(&mut subscriber),
        serde_json::json!(["EOSE", "snapshot"])
    );
}

/// A blocking nostrwire client, which offers permessage-deflate.
struct WireClient {
    socket: TcpStream,
    connection: nostrwire::client::Connection,
    encoder: nostrwire::client::Encoder,
    received: std::collections::VecDeque<String>,
}

impl WireClient {
    fn connect(addr: SocketAddr) -> Self {
        use nostrwire::client::{Connection, Received};
        let mut connection = Connection::new(&format!("ws://{addr}/"), [0; 32]).unwrap();
        let mut socket = TcpStream::connect(addr).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        socket.write_all(&connection.request()).unwrap();
        let mut buffer = [0; 4096];
        loop {
            let n = socket.read(&mut buffer).unwrap();
            assert!(n > 0, "relay closed during handshake");
            let mut input = &buffer[..n];
            if let Some(Received::Opened { encoder, .. }) = connection.receive(&mut input) {
                assert!(input.is_empty());
                return Self {
                    socket,
                    connection,
                    encoder,
                    received: Default::default(),
                };
            }
        }
    }

    fn send(&mut self, text: &str) {
        let frame = self.encoder.text(text);
        self.socket.write_all(&frame).unwrap();
    }

    fn read(&mut self) -> serde_json::Value {
        use nostrwire::client::Received;
        let mut buffer = [0; 4096];
        loop {
            if let Some(text) = self.received.pop_front() {
                return serde_json::from_str(&text).unwrap();
            }
            let n = self.socket.read(&mut buffer).unwrap();
            assert!(n > 0, "relay closed the connection");
            let mut input = &buffer[..n];
            while let Some(received) = self.connection.receive(&mut input) {
                match received {
                    Received::Message { text, .. } => self.received.push_back(text),
                    Received::Write(bytes) => self.socket.write_all(&bytes).unwrap(),
                    other => panic!("unexpected {other:?}"),
                }
            }
        }
    }
}

#[tokio::test]
async fn compressed_connection_serves_concurrent_subscriptions() {
    let _slot = SERVER_TEST_SLOTS.acquire().await.unwrap();
    let Some(server) = TestServer::start(test_common(), true).await else {
        return;
    };
    let addr = server.addr;

    tokio::task::spawn_blocking(move || {
        let mut client = WireClient::connect(addr);
        assert!(
            client.encoder.compresses(),
            "permessage-deflate was not agreed"
        );
        let keys = nostr_sdk::prelude::Keys::generate();
        let mut ids = std::collections::BTreeSet::new();
        for i in 0..30 {
            let event = nostr_sdk::prelude::EventBuilder::new(
                Kind::TextNote,
                format!("compressed note {i}"),
            )
            .finalize(&keys)
            .unwrap();
            client.send(&nostrwire::ClientMessage::event_json(&event.as_json()));
            assert_eq!(client.read(), serde_json::json!(["OK", event.id, true, ""]));
            ids.insert(event.id.to_hex());
        }

        let subscriptions = ["a", "b", "c"];
        for subscription in subscriptions {
            client.send(
                &serde_json::json!(["REQ", subscription, {"search": "compressed note"}])
                    .to_string(),
            );
        }
        let mut events: std::collections::BTreeMap<String, std::collections::BTreeSet<String>> =
            Default::default();
        let mut open = subscriptions.len();
        while open > 0 {
            let message = client.read();
            let subscription = message[1].as_str().unwrap().to_owned();
            match message[0].as_str().unwrap() {
                "EVENT" => {
                    let id = message[2]["id"].as_str().unwrap().to_owned();
                    events.entry(subscription).or_default().insert(id);
                }
                "EOSE" => open -= 1,
                other => panic!("unexpected {other}: {message}"),
            }
        }
        for subscription in subscriptions {
            assert_eq!(events[subscription], ids, "subscription {subscription}");
        }
    })
    .await
    .unwrap();

    server.stop().await;
}
