use axum::{extract::{Query, State}, response::{sse::{Event as SseEvent, KeepAlive, Sse}, IntoResponse}, Json};
use chrono::Utc;
use futures_util::stream::Stream;
use serde::Deserialize;
use serde_json::{json, Value};
use std::convert::Infallible;
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt as _;
use crate::features::{AppState, RealtimeEvent};

// â”€â”€ Realtime SSE â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

#[derive(Deserialize)]
pub(super) struct TopicQuery {
    #[serde(default = "def_general")]
    topic: String,
}

fn def_general() -> String {
    "general".to_string()
}

pub async fn broadcast_realtime_event(
    state: &AppState,
    topic: &str,
    event_name: &str,
    payload: Value,
) -> usize {
    let key = if topic.trim().is_empty() {
        "general".to_string()
    } else {
        topic.trim().to_string()
    };
    let guard = state.realtime_hub.read().await;
    if let Some(tx) = guard.get(&key) {
        let receivers = tx.receiver_count();
        let _ = tx.send(RealtimeEvent {
            event: event_name.to_string(),
            data: payload,
        });
        receivers
    } else {
        0
    }
}

pub(super) async fn realtime_stream(
    State(state): State<AppState>,
    Query(q): Query<TopicQuery>,
) -> Sse<impl Stream<Item = Result<SseEvent, Infallible>>> {
    let topic = if q.topic.trim().is_empty() {
        "general".to_string()
    } else {
        q.topic.trim().to_string()
    };

    let rx = {
        let mut guard = state.realtime_hub.write().await;
        let tx = guard
            .entry(topic.clone())
            .or_insert_with(|| broadcast::channel(256).0);
        tx.subscribe()
    };

    let initial = tokio_stream::once(Ok(SseEvent::default().event("CONNECTED").data(
        json!({
            "status": "connected",
            "topic": topic,
            "timestamp": Utc::now().timestamp_millis()
        })
        .to_string(),
    )));

    let updates = BroadcastStream::new(rx).filter_map(|msg| match msg {
        Ok(ev) => Some(Ok(SseEvent::default()
            .event(ev.event)
            .data(ev.data.to_string()))),
        Err(_) => None,
    });

    Sse::new(initial.chain(updates)).keep_alive(KeepAlive::default())
}

pub(super) async fn realtime_broadcast(
    State(state): State<AppState>,
    Query(q): Query<TopicQuery>,
    Json(payload): Json<Value>,
) -> impl IntoResponse {
    let topic = if q.topic.trim().is_empty() {
        "general".to_string()
    } else {
        q.topic.trim().to_string()
    };
    let count = broadcast_realtime_event(&state, &topic, "DATA_CHANGE", payload).await;
    Json(json!({
        "success": true,
        "topic": topic,
        "deliveredCount": count
    }))
}

