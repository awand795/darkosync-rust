use axum::{extract::{Path, Query, State}, http::StatusCode, response::IntoResponse, Json};
use chrono::{Datelike, NaiveDate, NaiveDateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::Row;
use crate::features::AppState;

// â”€â”€ Sequence Registry â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

#[derive(Deserialize)]
pub(super) struct SeqKeyQuery {
    key: String,
}

#[derive(Deserialize)]
pub(super) struct SeqResetQuery {
    #[serde(default)]
    value: i64,
}

fn should_reset_seq(reset_type: &str, last_reset: Option<NaiveDate>, today: NaiveDate) -> bool {
    let Some(last) = last_reset else {
        return !reset_type.eq_ignore_ascii_case("NEVER");
    };
    match reset_type.to_ascii_uppercase().as_str() {
        "DAILY" => last != today,
        "MONTHLY" => last.year() != today.year() || last.month() != today.month(),
        "YEARLY" => last.year() != today.year(),
        _ => false,
    }
}

fn format_sequence(
    prefix: &str,
    suffix: &str,
    value: i64,
    pad_length: i32,
    date_format: &str,
    date_sep: &str,
    today: NaiveDate,
) -> String {
    let mut parts = Vec::new();
    if !prefix.trim().is_empty() {
        parts.push(prefix.trim().to_string());
    }
    if !date_format.trim().is_empty() {
        let chrono_fmt = date_format
            .replace("yyyy", "%Y")
            .replace("YYYY", "%Y")
            .replace("yy", "%y")
            .replace("MM", "%m")
            .replace("dd", "%d")
            .replace("DD", "%d");
        parts.push(today.format(&chrono_fmt).to_string());
    }
    let width = pad_length.max(1) as usize;
    parts.push(format!("{value:0width$}"));
    if !suffix.trim().is_empty() {
        parts.push(suffix.trim().to_string());
    }
    let sep = if date_sep.is_empty() { "-" } else { date_sep };
    parts.join(sep)
}

pub(super) async fn list_sequences(State(state): State<AppState>) -> impl IntoResponse {
    match sqlx::query(
        "SELECT id, seq_key, description, prefix, suffix, current_value, pad_length, reset_type, date_format, date_separator, last_reset_date, created_at, updated_at FROM sch_sync.sequence_registry ORDER BY seq_key",
    )
    .fetch_all(&state.pg)
    .await
    {
        Ok(rows) => {
            let list: Vec<Value> = rows
                .into_iter()
                .map(|r| {
                    json!({
                        "id": r.try_get::<i64, _>("id").unwrap_or(0),
                        "seq_key": r.try_get::<String, _>("seq_key").unwrap_or_default(),
                        "description": r.try_get::<Option<String>, _>("description").ok().flatten(),
                        "prefix": r.try_get::<Option<String>, _>("prefix").ok().flatten(),
                        "suffix": r.try_get::<Option<String>, _>("suffix").ok().flatten(),
                        "current_value": r.try_get::<i64, _>("current_value").unwrap_or(0),
                        "pad_length": r.try_get::<i32, _>("pad_length").unwrap_or(3),
                        "reset_type": r.try_get::<String, _>("reset_type").unwrap_or_default(),
                        "date_format": r.try_get::<Option<String>, _>("date_format").ok().flatten(),
                        "date_separator": r.try_get::<Option<String>, _>("date_separator").ok().flatten(),
                        "last_reset_date": r.try_get::<Option<NaiveDate>, _>("last_reset_date").ok().flatten().map(|d| d.to_string()),
                        "created_at": r.try_get::<Option<NaiveDateTime>, _>("created_at").ok().flatten().map(|d| d.to_string()),
                        "updated_at": r.try_get::<Option<NaiveDateTime>, _>("updated_at").ok().flatten().map(|d| d.to_string())
                    })
                })
                .collect();
            (StatusCode::OK, Json(json!(list)))
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn create_sequence(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let seq_key = body.get("seq_key").and_then(|v| v.as_str()).unwrap_or("").trim();
    if seq_key.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "seq_key is required" })));
    }
    let desc = body.get("description").and_then(|v| v.as_str()).unwrap_or("");
    let prefix = body.get("prefix").and_then(|v| v.as_str()).unwrap_or("");
    let suffix = body.get("suffix").and_then(|v| v.as_str()).unwrap_or("");
    let pad = body
        .get("pad_length")
        .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok())))
        .unwrap_or(3) as i32;
    let reset_type = body
        .get("reset_type")
        .and_then(|v| v.as_str())
        .unwrap_or("NEVER")
        .to_ascii_uppercase();
    let dfmt = body.get("date_format").and_then(|v| v.as_str()).unwrap_or("");
    let dsep = body.get("date_separator").and_then(|v| v.as_str()).unwrap_or("-");

    match sqlx::query(
        r#"
        INSERT INTO sch_sync.sequence_registry (seq_key, description, prefix, suffix, pad_length, reset_type, date_format, date_separator, last_reset_date)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,CURRENT_DATE)
        ON CONFLICT (seq_key) DO UPDATE SET
            description = EXCLUDED.description,
            prefix = EXCLUDED.prefix,
            suffix = EXCLUDED.suffix,
            pad_length = EXCLUDED.pad_length,
            reset_type = EXCLUDED.reset_type,
            date_format = EXCLUDED.date_format,
            date_separator = EXCLUDED.date_separator,
            updated_at = NOW()
        "#,
    )
    .bind(seq_key)
    .bind(desc)
    .bind(prefix)
    .bind(suffix)
    .bind(pad)
    .bind(&reset_type)
    .bind(dfmt)
    .bind(dsep)
    .execute(&state.pg)
    .await
    {
        Ok(_) => (
            StatusCode::OK,
            Json(json!({ "message": format!("Sequence '{seq_key}' saved successfully.") })),
        ),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn next_sequence(
    State(state): State<AppState>,
    Query(q): Query<SeqKeyQuery>,
) -> impl IntoResponse {
    let mut tx = match state.pg.begin().await {
        Ok(t) => t,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    };
    let row_opt = sqlx::query(
        "SELECT prefix, suffix, current_value, pad_length, reset_type, date_format, date_separator, last_reset_date FROM sch_sync.sequence_registry WHERE seq_key = $1 FOR UPDATE",
    )
    .bind(&q.key)
    .fetch_optional(&mut *tx)
    .await;

    let row = match row_opt {
        Ok(Some(r)) => r,
        Ok(None) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("Sequence not found: {}", q.key) })),
            )
        }
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    };

    let prefix: String = row.try_get::<Option<String>, _>("prefix").ok().flatten().unwrap_or_default();
    let suffix: String = row.try_get::<Option<String>, _>("suffix").ok().flatten().unwrap_or_default();
    let cur: i64 = row.try_get("current_value").unwrap_or(0);
    let pad: i32 = row.try_get("pad_length").unwrap_or(3);
    let reset_type: String = row.try_get("reset_type").unwrap_or_else(|_| "NEVER".to_string());
    let dfmt: String = row.try_get::<Option<String>, _>("date_format").ok().flatten().unwrap_or_default();
    let dsep: String = row.try_get::<Option<String>, _>("date_separator").ok().flatten().unwrap_or_else(|| "-".to_string());
    let last_reset: Option<NaiveDate> = row.try_get("last_reset_date").ok().flatten();

    let today = Utc::now()
        .with_timezone(&chrono::FixedOffset::east_opt(7 * 3600).unwrap())
        .date_naive();
    let next_val = if should_reset_seq(&reset_type, last_reset, today) {
        1
    } else {
        cur + 1
    };

    if let Err(e) = sqlx::query(
        "UPDATE sch_sync.sequence_registry SET current_value = $2, last_reset_date = $3, updated_at = NOW() WHERE seq_key = $1",
    )
    .bind(&q.key)
    .bind(next_val)
    .bind(today)
    .execute(&mut *tx)
    .await
    {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() })));
    }

    if let Err(e) = tx.commit().await {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() })));
    }

    let formatted = format_sequence(&prefix, &suffix, next_val, pad, &dfmt, &dsep, today);
    (
        StatusCode::OK,
        Json(json!({
            "key": q.key,
            "value": next_val,
            "formatted": formatted,
            "date": today.format("%Y-%m-%d").to_string()
        })),
    )
}

pub(super) async fn preview_sequence(
    State(state): State<AppState>,
    Query(q): Query<SeqKeyQuery>,
) -> impl IntoResponse {
    let row = match sqlx::query(
        "SELECT prefix, suffix, current_value, pad_length, reset_type, date_format, date_separator, last_reset_date FROM sch_sync.sequence_registry WHERE seq_key = $1",
    )
    .bind(&q.key)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(r)) => r,
        Ok(None) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("Sequence not found: {}", q.key) })),
            )
        }
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    };

    let prefix: String = row.try_get::<Option<String>, _>("prefix").ok().flatten().unwrap_or_default();
    let suffix: String = row.try_get::<Option<String>, _>("suffix").ok().flatten().unwrap_or_default();
    let cur: i64 = row.try_get("current_value").unwrap_or(0);
    let pad: i32 = row.try_get("pad_length").unwrap_or(3);
    let reset_type: String = row.try_get("reset_type").unwrap_or_else(|_| "NEVER".to_string());
    let dfmt: String = row.try_get::<Option<String>, _>("date_format").ok().flatten().unwrap_or_default();
    let dsep: String = row.try_get::<Option<String>, _>("date_separator").ok().flatten().unwrap_or_else(|| "-".to_string());
    let last_reset: Option<NaiveDate> = row.try_get("last_reset_date").ok().flatten();

    let today = Utc::now()
        .with_timezone(&chrono::FixedOffset::east_opt(7 * 3600).unwrap())
        .date_naive();
    let will_reset = should_reset_seq(&reset_type, last_reset, today);
    let next_val = if will_reset { 1 } else { cur + 1 };
    let formatted = format_sequence(&prefix, &suffix, next_val, pad, &dfmt, &dsep, today);

    (
        StatusCode::OK,
        Json(json!({
            "key": q.key,
            "current": cur,
            "next_value": next_val,
            "formatted": formatted,
            "will_reset": will_reset
        })),
    )
}

pub(super) async fn delete_sequence(
    State(state): State<AppState>,
    Path(key): Path<String>,
) -> impl IntoResponse {
    match sqlx::query("DELETE FROM sch_sync.sequence_registry WHERE seq_key = $1")
        .bind(&key)
        .execute(&state.pg)
        .await
    {
        Ok(res) if res.rows_affected() > 0 => {
            (StatusCode::OK, Json(json!({ "message": "Sequence deleted." })))
        }
        Ok(_) => (StatusCode::NOT_FOUND, Json(json!({ "error": "Not found" }))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn reset_sequence(
    State(state): State<AppState>,
    Path(key): Path<String>,
    Query(q): Query<SeqResetQuery>,
) -> impl IntoResponse {
    match sqlx::query(
        "UPDATE sch_sync.sequence_registry SET current_value = $2, last_reset_date = CURRENT_DATE, updated_at = NOW() WHERE seq_key = $1",
    )
    .bind(&key)
    .bind(q.value)
    .execute(&state.pg)
    .await
    {
        Ok(res) if res.rows_affected() > 0 => (
            StatusCode::OK,
            Json(json!({ "message": format!("Sequence reset to {}.", q.value) })),
        ),
        Ok(_) => (StatusCode::NOT_FOUND, Json(json!({ "error": "Not found" }))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

