use nostrwire::{Event, KindClass};
use std::sync::Arc;

use crate::app_state::AppState;
use crate::db_adapter::insert_event_json;

/// Store a verified event, or broadcast it to live subscriptions when it is ephemeral.
pub async fn handle_update(state: Arc<AppState>, event: &Event) -> anyhow::Result<()> {
    if KindClass::of(event.kind) == KindClass::Ephemeral {
        let _ = state.ephemeral_events.send(Arc::new(event.clone()));
        return Ok(());
    }

    let db = state.db.clone();
    let raw = event.to_json();
    tokio::task::spawn_blocking(move || insert_event_json(&db, &raw)).await??;
    Ok(())
}
