use serde_json::{json, Map, Value};
use sqlx::postgres::PgListener;
use sqlx::Row;
use std::collections::{HashMap, HashSet};
use std::time::Instant;
use uuid::Uuid;

use crate::features::telegram::sender::{
    enqueue_telegram_task, insert_telegram_log, render_telegram_template, resolve_recipient_targets,
    send_telegram_message_with_outcome, SendOutcome,
};
use crate::features::telegram::{execute_watcher_polling_cycle, row_to_watcher};
use crate::features::AppState;
use crate::infra::db_drivers;

pub(super) async fn telegram_polling_loop(state: AppState) {
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    let mut offsets: HashMap<String, i64> = HashMap::new();
    let mut seen: HashSet<String> = HashSet::new();

    loop {
        let bots = sqlx::query("SELECT id, bot_token FROM telegram_bot_configs WHERE is_polling_active = TRUE")
            .fetch_all(&state.pg)
            .await
            .unwrap_or_default();
        for b in &bots {
            let bot_id: String = b.try_get("id").unwrap_or_default();
            let bot_token: String = b.try_get("bot_token").unwrap_or_default();
            let off = offsets.get(&bot_id).copied().unwrap_or(0);
            let url = format!("https://api.telegram.org/bot{bot_token}/getUpdates?offset={off}&limit=30&timeout=2");
            let Ok(resp) = state.http.get(&url).send().await else { continue };
            let Ok(val) = resp.json::<Value>().await else { continue };
            let Some(updates) = val["result"].as_array() else { continue };

            for upd in updates {
                if let Some(uid) = upd["update_id"].as_i64() {
                    offsets.insert(bot_id.clone(), uid + 1);
                }
                let msg = &upd["message"];
                if !msg.is_object() {
                    continue;
                }
                let msg_id = msg["message_id"].as_i64().unwrap_or(0);
                let chat_id = msg["chat"]["id"].as_i64().map(|n| n.to_string()).unwrap_or_default();
                if chat_id.is_empty() {
                    continue;
                }
                let dedup = format!("{bot_id}:{chat_id}:{msg_id}");
                if !seen.insert(dedup) {
                    continue;
                }
                if seen.len() > 2000 {
                    seen.clear();
                }

                let fname = msg["from"]["first_name"].as_str().unwrap_or("");
                let lname = msg["from"]["last_name"].as_str().unwrap_or("");
                let uname = msg["from"]["username"].as_str().unwrap_or("");
                let text = msg["text"].as_str().unwrap_or("").trim();
                let contact_phone = msg["contact"]["phone_number"].as_str().map(str::to_string);

                let extracted_phone = contact_phone.or_else(|| {
                    let clean = text.trim_start_matches("/start").trim();
                    if clean.starts_with("08") || clean.starts_with("+62") || clean.starts_with("62") {
                        Some(clean.to_string())
                    } else {
                        None
                    }
                });

                if let Some(phone) = extracted_phone {
                    let cid_uuid = Uuid::new_v4().to_string();
                    let _ = sqlx::query(
                        r#"
                        INSERT INTO telegram_contacts (id, bot_id, chat_id, phone_number, first_name, last_name, username, is_active)
                        VALUES ($1,$2,$3,$4,$5,$6,$7,TRUE)
                        ON CONFLICT (bot_id, chat_id) DO UPDATE SET
                            phone_number = EXCLUDED.phone_number, first_name = EXCLUDED.first_name,
                            last_name = EXCLUDED.last_name, username = EXCLUDED.username, is_active = TRUE, updated_at = CURRENT_TIMESTAMP
                        "#,
                    )
                    .bind(&cid_uuid)
                    .bind(&bot_id)
                    .bind(&chat_id)
                    .bind(&phone)
                    .bind(fname)
                    .bind(lname)
                    .bind(uname)
                    .execute(&state.pg)
                    .await;

                    let reply = json!({
                        "chat_id": chat_id,
                        "text": format!("✅ Nomor {phone} berhasil terdaftar untuk notifikasi Darkosync!"),
                        "reply_markup": { "remove_keyboard": true }
                    });
                    let _ = state.http.post(format!("https://api.telegram.org/bot{bot_token}/sendMessage")).json(&reply).send().await;
                } else if text.starts_with("/start") {
                    let reply = json!({
                        "chat_id": chat_id,
                        "text": "Halo! Silakan kirim nomor HP Anda atau tekan tombol di bawah untuk registrasi notifikasi.",
                        "reply_markup": {
                            "keyboard": [[{ "text": "📱 Bagikan Nomor HP Saya", "request_contact": true }]],
                            "resize_keyboard": true,
                            "one_time_keyboard": true
                        }
                    });
                    let _ = state.http.post(format!("https://api.telegram.org/bot{bot_token}/sendMessage")).json(&reply).send().await;
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    }
}

pub(super) async fn telegram_watcher_loop(state: AppState) {
    let mut last_run: HashMap<String, Instant> = HashMap::new();
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        let rows = sqlx::query("SELECT id, poll_interval_seconds FROM telegram_watchers WHERE is_active = TRUE AND watcher_type = 'POLLING_WATERMARK'")
            .fetch_all(&state.pg)
            .await
            .unwrap_or_default();
        for r in rows {
            let wid: String = r.try_get("id").unwrap_or_default();
            let interval = r.try_get::<i32, _>("poll_interval_seconds").unwrap_or(5).max(2) as u64;
            let due = last_run
                .get(&wid)
                .map(|t| t.elapsed().as_secs() >= interval)
                .unwrap_or(true);
            if due {
                last_run.insert(wid.clone(), Instant::now());
                let st = state.clone();
                tokio::spawn(async move {
                    let _ = execute_watcher_polling_cycle(&st, &wid, false).await;
                });
            }
        }
    }
}

pub(super) async fn pg_listen_notify_watcher_loop(state: AppState) {
    let spawned = std::sync::Arc::new(tokio::sync::Mutex::new(HashSet::<String>::new()));
    loop {
        let rows = sqlx::query("SELECT id FROM telegram_watchers WHERE is_active = TRUE AND watcher_type = 'PG_LISTEN_NOTIFY'")
            .fetch_all(&state.pg)
            .await
            .unwrap_or_default();
        for r in rows {
            let wid: String = r.try_get("id").unwrap_or_default();
            let mut guard = spawned.lock().await;
            if guard.insert(wid.clone()) {
                tokio::spawn(run_single_pg_listener(state.clone(), wid, spawned.clone()));
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(15)).await;
    }
}

async fn run_single_pg_listener(
    state: AppState,
    wid: String,
    spawned: std::sync::Arc<tokio::sync::Mutex<HashSet<String>>>,
) {
    loop {
        let row_opt = sqlx::query("SELECT * FROM telegram_watchers WHERE id = $1")
            .bind(&wid)
            .fetch_optional(&state.pg)
            .await
            .ok()
            .flatten();
        let Some(row) = row_opt else {
            spawned.lock().await.remove(&wid);
            return;
        };
        let w = row_to_watcher(&row);
        if !w.active || !w.watcher_type.eq_ignore_ascii_case("PG_LISTEN_NOTIFY") {
            spawned.lock().await.remove(&wid);
            return;
        }
        let cid = w.connection_id.as_deref().unwrap_or("");
        let channel = w.pg_channel_name.as_deref().unwrap_or("").trim().to_string();
        if cid.is_empty() || channel.is_empty() {
            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
            continue;
        }
        let Ok(spec) = db_drivers::load_conn_spec_by_id(&state.pg, cid).await else {
            let _ = sqlx::query("UPDATE telegram_watchers SET last_status='RETRYING', last_message='Connection not found' WHERE id=$1").bind(&wid).execute(&state.pg).await;
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            continue;
        };
        let Ok(pool) = db_drivers::connect_pg(&spec, &state.ssh).await else {
            let _ = sqlx::query("UPDATE telegram_watchers SET last_status='RETRYING', last_message='PG connect failed' WHERE id=$1").bind(&wid).execute(&state.pg).await;
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            continue;
        };
        let Ok(mut listener) = PgListener::connect_with(&pool).await else {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            continue;
        };
        if listener.listen(&channel).await.is_err() {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            continue;
        }
        let _ = sqlx::query("UPDATE telegram_watchers SET last_status='LISTENING', last_message=$2 WHERE id=$1")
            .bind(&wid)
            .bind(format!("Listening on channel {channel}"))
            .execute(&state.pg)
            .await;

        while let Ok(notif) = listener.recv().await {
            let payload_str = notif.payload();
            let parsed: Value = serde_json::from_str(payload_str).unwrap_or_else(|_| json!({ "payload": payload_str }));
            let items: Vec<Map<String, Value>> = match parsed {
                Value::Array(arr) => arr.into_iter().filter_map(|v| v.as_object().cloned()).collect(),
                Value::Object(m) => vec![m],
                _ => vec![],
            };
            let Ok(Some(bot_row)) = sqlx::query("SELECT name, bot_token FROM telegram_bot_configs WHERE id=$1 LIMIT 1").bind(&w.bot_id).fetch_optional(&state.pg).await else {
                continue;
            };
            let bot_token: String = bot_row.try_get("bot_token").unwrap_or_default();
            let bot_name: String = bot_row.try_get("name").unwrap_or_default();
            let masters: Vec<String> = w.master_recipient_ids.as_deref().unwrap_or("")
                .split(|c: char| c == ',' || c == ';' || c == '\n')
                .map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect();

            let exec_id = format!("tgw-{}", &Uuid::new_v4().to_string()[..8]);
            let sched_label = format!("[Watcher] {}", w.name);
            let pcol = w.phone_column_name.as_deref().unwrap_or("user_hp");
            let mut sent_total = 0i64;
            for item in items {
                let final_rows = if let Some(enrich_sql) = w.sql_query.as_deref().filter(|s| !s.trim().is_empty()) {
                    let p: HashMap<String, Value> = item.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                    db_drivers::execute_named_sql(&spec, &state.ssh, enrich_sql, &p, false)
                        .await
                        .map(|r| r.rows)
                        .unwrap_or_else(|_| vec![item])
                } else {
                    vec![item]
                };

                for (idx, row_map) in final_rows.iter().enumerate() {
                    let msg = render_telegram_template(&w.template_message, row_map);
                    let targets = resolve_recipient_targets(&state.pg, &w.bot_id, &w.recipient_mode, &masters, row_map, pcol, idx).await;
                    for t in targets {
                        let Some(target_cid) = t.chat_id else {
                            let err_msg = t.error.unwrap_or_else(|| "Belum klik START pada bot Telegram ini".into());
                            insert_telegram_log(&state.pg, &exec_id, Some(&w.id), Some(&sched_label), &w.bot_id, &bot_name, "PG_LISTEN_NOTIFY", 1, 0, 1, "GAGAL", &err_msg, &t.name, &t.phone, &msg).await;
                            continue;
                        };
                        let task = json!({
                            "id": Uuid::new_v4().to_string(),
                            "executionId": exec_id,
                            "botToken": bot_token,
                            "chatId": target_cid,
                            "message": msg,
                            "scheduleId": w.id,
                            "scheduleName": sched_label,
                            "botId": w.bot_id,
                            "botName": bot_name,
                            "triggerType": "PG_LISTEN_NOTIFY",
                            "recipientName": t.name,
                            "recipientPhone": t.phone,
                            "round": 0,
                        });
                        if enqueue_telegram_task(&state.redis, &task).await {
                            sent_total += 1;
                        } else {
                            match send_telegram_message_with_outcome(&state.http, &state.tg_rate_limiter, &bot_token, &target_cid, &msg, 3).await {
                                SendOutcome::Success => {
                                    sent_total += 1;
                                    let det = format!("Terkirim ke Telegram (chat_id: {target_cid})");
                                    insert_telegram_log(&state.pg, &exec_id, Some(&w.id), Some(&sched_label), &w.bot_id, &bot_name, "PG_LISTEN_NOTIFY", 1, 1, 0, "BERHASIL", &det, &t.name, &t.phone, &msg).await;
                                }
                                SendOutcome::RetryableFailure(e) | SendOutcome::PermanentFailure(e) => {
                                    insert_telegram_log(&state.pg, &exec_id, Some(&w.id), Some(&sched_label), &w.bot_id, &bot_name, "PG_LISTEN_NOTIFY", 1, 0, 1, "GAGAL", &e, &t.name, &t.phone, &msg).await;
                                }
                            }
                        }
                    }
                }
            }
            if sent_total > 0 {
                let _ = sqlx::query(
                    "UPDATE telegram_watchers SET total_sent_count=COALESCE(total_sent_count,0)+$2, last_triggered_at=CURRENT_TIMESTAMP, last_status='SUCCESS' WHERE id=$1",
                ).bind(&wid).bind(sent_total).execute(&state.pg).await;
            }
        }
        let _ = sqlx::query("UPDATE telegram_watchers SET last_status='RETRYING', last_message='Listener disconnected, reconnecting' WHERE id=$1")
            .bind(&wid).execute(&state.pg).await;
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}
