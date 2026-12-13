pub mod app_state;
pub mod client_addr;
pub mod config;
pub mod db_adapter;
pub mod index;
pub mod maintenance;
pub mod negentropy_sync;
pub mod relay_client;
pub mod relay_sender;
pub mod search;

const SOCKET_WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

#[cfg(test)]
fn test_event(kind: u16, content: &str) -> nostrwire::Event {
    use nostr_sdk::prelude::{EventBuilder, FinalizeEvent, Keys, Kind};
    let event = EventBuilder::new(Kind::from(kind), content)
        .finalize(&Keys::generate())
        .unwrap();
    nostrwire::Event::from_json(&event.as_json()).unwrap()
}
