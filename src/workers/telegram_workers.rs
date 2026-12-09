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
        let bots = sqlx::query("SELECT id, name, bot_token FROM telegram_bot_configs WHERE is_polling_active = TRUE")
            .fetch_all(&state.pg)
            .await
            .unwrap_or_default();
        for b in &bots {
            let bot_id: String = b.try_get("id").unwrap_or_default();
            let bot_name: String = b.try_get::<Option<String>, _>("name").ok().flatten().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| "Darkosync".into());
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
                    if clean.starts_with("08") || clean.starts_with("+62") || clean.starts_with("62") || clean.starts_with('+') {
                        let digits: String = clean.chars().filter(|c| c.is_ascii_digit()).collect();
                        if (9..=15).contains(&digits.len()) {
                            Some(digits)
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                }).map(|raw| {
                    let digits: String = raw.chars().filter(|c| c.is_ascii_digit()).collect();
                    if let Some(rest) = digits.strip_prefix("08") {
                        format!("628{rest}")
                    } else {
                        digits
                    }
                }).filter(|p| !p.is_empty());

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

                    let esc = crate::features::core::notifications::escape_html;
                    let reply = json!({
                        "chat_id": chat_id,
                        "text": format!("✅ <b>Registrasi Berhasil!</b>\nNomor <code>{phone}</code> berhasil terdaftar untuk notifikasi <b>{}</b>.", esc(&bot_name)),
                        "parse_mode": "HTML",
                        "reply_markup": { "remove_keyboard": true }
                    });
                    let _ = state.http.post(format!("https://api.telegram.org/bot{bot_token}/sendMessage")).json(&reply).send().await;
                } else if text.starts_with("/start") {
                    let esc = crate::features::core::notifications::escape_html;
                    let existing_phone: Option<String> = sqlx::query_scalar(
                        "SELECT phone_number FROM telegram_contacts WHERE bot_id = $1 AND chat_id = $2 LIMIT 1",
                    )
                    .bind(&bot_id)
                    .bind(&chat_id)
                    .fetch_optional(&state.pg)
                    .await
                    .ok()
                    .flatten()
                    .flatten()
                    .filter(|s: &String| !s.trim().is_empty());

                    if let Some(ep) = existing_phone {
                        let greet_name = if fname.trim().is_empty() { "Anda".to_string() } else { esc(fname.trim()) };
                        let reply = json!({
                            "chat_id": chat_id,
                            "text": format!("✅ <b>Anda Sudah Terdaftar!</b>\nHalo <b>{greet_name}</b>, akun Telegram Anda sudah terhubung ke <b>{}</b> dengan nomor HP: <code>{ep}</code>.\n\nJika ingin memperbarui nomor HP, silakan tekan tombol di bawah:", esc(&bot_name)),
                            "parse_mode": "HTML",
                            "reply_markup": {
                                "keyboard": [[{ "text": "📱 Perbarui Nomor HP Saya", "request_contact": true }]],
                                "resize_keyboard": true,
                                "one_time_keyboard": false,
                                "is_persistent": true
                            }
                        });
                        let _ = state.http.post(format!("https://api.telegram.org/bot{bot_token}/sendMessage")).json(&reply).send().await;
                    } else {
                        let cid_uuid = Uuid::new_v4().to_string();
                        let _ = sqlx::query(
                            r#"
                            INSERT INTO telegram_contacts (id, bot_id, chat_id, phone_number, first_name, last_name, username, is_active)
                            VALUES ($1,$2,$3,NULL,$4,$5,$6,TRUE)
                            ON CONFLICT (bot_id, chat_id) DO UPDATE SET
                                first_name = EXCLUDED.first_name, last_name = EXCLUDED.last_name,
                                username = EXCLUDED.username, updated_at = CURRENT_TIMESTAMP
                            "#,
                        )
                        .bind(&cid_uuid)
                        .bind(&bot_id)
                        .bind(&chat_id)
                        .bind(fname)
                        .bind(lname)
                        .bind(uname)
                        .execute(&state.pg)
                        .await;

                        let reply = json!({
                            "chat_id": chat_id,
                            "text": format!("👋 <b>Halo!</b>\nSelamat datang di <b>{}</b>.\nSilakan kirim nomor HP Anda atau tekan tombol di bawah untuk registrasi notifikasi.", esc(&bot_name)),
                            "parse_mode": "HTML",
                            "reply_markup": {
                                "keyboard": [[{ "text": "📱 Bagikan Nomor HP Saya", "request_contact": true }]],
                                "resize_keyboard": true,
                                "one_time_keyboard": false,
                                "is_persistent": true
                            }
                        });
                        let _ = state.http.post(format!("https://api.telegram.org/bot{bot_token}/sendMessage")).json(&reply).send().await;
                    }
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
                    if let Err(e) = execute_watcher_polling_cycle(&st, &wid, false).await {
                        let _ = sqlx::query(
                            "UPDATE telegram_watchers SET last_status='FAILED', last_message=$2, last_triggered_at=CURRENT_TIMESTAMP WHERE id=$1",
                        )
                        .bind(&wid)
                        .bind(&e)
                        .execute(&st.pg)
                        .await;
                    }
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
        let channel: String = w
            .pg_channel_name
            .as_deref()
            .unwrap_or("")
            .trim()
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect();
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

        let mut check_tick = tokio::time::interval(std::time::Duration::from_secs(5));
        loop {
            let notif = tokio::select! {
                _ = check_tick.tick() => {
                    let still_active: Option<bool> = sqlx::query_scalar(
                        "SELECT is_active FROM telegram_watchers WHERE id = $1 AND watcher_type = 'PG_LISTEN_NOTIFY'",
                    )
                    .bind(&wid)
                    .fetch_optional(&state.pg)
                    .await
                    .ok()
                    .flatten();
                    if still_active != Some(true) {
                        let _ = listener.unlisten_all().await;
                        spawned.lock().await.remove(&wid);
                        return;
                    }
                    continue;
                }
                res = listener.recv() => match res {
                    Ok(n) => n,
                    Err(_) => break,
                }
            };
            // Re-fetch latest watcher config from DB on every notification (so template/SQL/recipient edits apply immediately)
            let w_cur = match sqlx::query("SELECT * FROM telegram_watchers WHERE id = $1").bind(&wid).fetch_optional(&state.pg).await {
                Ok(Some(latest_r)) => row_to_watcher(&latest_r),
                _ => {
                    let _ = listener.unlisten_all().await;
                    spawned.lock().await.remove(&wid);
                    return;
                }
            };
            if !w_cur.active {
                let _ = listener.unlisten_all().await;
                spawned.lock().await.remove(&wid);
                return;
            }
            let payload_str = notif.payload();
            let parsed: Value = serde_json::from_str(payload_str).unwrap_or_else(|_| json!({ "payload": payload_str }));
            let items: Vec<Map<String, Value>> = match parsed {
                Value::Array(arr) => arr.into_iter().filter_map(|v| v.as_object().cloned()).collect(),
                Value::Object(m) => vec![m],
                _ => vec![],
            };
            let Ok(Some(bot_row)) = sqlx::query("SELECT name, bot_token FROM telegram_bot_configs WHERE id=$1 LIMIT 1").bind(&w_cur.bot_id).fetch_optional(&state.pg).await else {
                continue;
            };
            let bot_token: String = bot_row.try_get("bot_token").unwrap_or_default();
            let bot_name: String = bot_row.try_get("name").unwrap_or_default();
            let masters: Vec<String> = w_cur.master_recipient_ids.as_deref().unwrap_or("")
                .split(|c: char| c == ',' || c == ';' || c == '\n')
                .map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect();

            let exec_id = format!("tgw-{}", &Uuid::new_v4().to_string()[..8]);
            let sched_label = format!("[Watcher] {}", w_cur.name);
            let pcol = w_cur.phone_column_name.as_deref().unwrap_or("user_hp");
            let mut sent_total = 0i64;
            let mut failed_total = 0i64;
            for item in items {
                let final_rows = if let Some(enrich_sql) = w_cur.sql_query.as_deref().filter(|s| !s.trim().is_empty()) {
                    let p: HashMap<String, Value> = item.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                    match db_drivers::execute_named_sql(&spec, &state.ssh, enrich_sql, &p, false).await {
                        Ok(r) => r.rows,
                        Err(_) => Vec::new(),
                    }
                } else {
                    vec![item]
                };

                for (idx, row_map) in final_rows.iter().enumerate() {
                    let msg = render_telegram_template(&w_cur.template_message, row_map);
                    let targets = resolve_recipient_targets(&state.pg, &w_cur.bot_id, &w_cur.recipient_mode, &masters, row_map, pcol, idx).await;
                    for t in targets {
                        let Some(target_cid) = t.chat_id else {
                            failed_total += 1;
                            let err_msg = t.error.unwrap_or_else(|| "Belum klik START pada bot Telegram ini".into());
                            insert_telegram_log(&state.pg, &exec_id, Some(&w_cur.id), Some(&sched_label), &w_cur.bot_id, &bot_name, "PG_LISTEN_NOTIFY", 1, 0, 1, "GAGAL", &err_msg, &t.name, &t.phone, &msg).await;
                            continue;
                        };
                        let task = json!({
                            "id": Uuid::new_v4().to_string(),
                            "executionId": exec_id,
                            "botToken": bot_token,
                            "chatId": target_cid,
                            "message": msg,
                            "scheduleId": w_cur.id,
                            "scheduleName": sched_label,
                            "botId": w_cur.bot_id,
                            "botName": bot_name,
                            "triggerType": "PG_LISTEN_NOTIFY",
                            "recipientName": t.name,
                            "recipientPhone": t.phone,
                            "round": 0,
                        });
                        if state.config.scheduling_enabled && enqueue_telegram_task(&state.redis, &task).await {
                            sent_total += 1;
                        } else {
                            match send_telegram_message_with_outcome(&state.http, &state.tg_rate_limiter, &bot_token, &target_cid, &msg, 3).await {
                                SendOutcome::Success => {
                                    sent_total += 1;
                                    let det = format!("Terkirim ke Telegram (chat_id: {target_cid})");
                                    insert_telegram_log(&state.pg, &exec_id, Some(&w_cur.id), Some(&sched_label), &w_cur.bot_id, &bot_name, "PG_LISTEN_NOTIFY", 1, 1, 0, "BERHASIL", &det, &t.name, &t.phone, &msg).await;
                                }
                                SendOutcome::RetryableFailure(e) | SendOutcome::PermanentFailure(e) => {
                                    failed_total += 1;
                                    insert_telegram_log(&state.pg, &exec_id, Some(&w_cur.id), Some(&sched_label), &w_cur.bot_id, &bot_name, "PG_LISTEN_NOTIFY", 1, 0, 1, "GAGAL", &e, &t.name, &t.phone, &msg).await;
                                }
                            }
                        }
                    }
                }
            }
            if sent_total > 0 || failed_total > 0 {
                let st_label = if sent_total > 0 && failed_total == 0 {
                    "SUCCESS"
                } else if sent_total > 0 {
                    "PARTIAL"
                } else {
                    "FAILED"
                };
                let _ = sqlx::query(
                    "UPDATE telegram_watchers SET total_sent_count=COALESCE(total_sent_count,0)+$2, last_triggered_at=CURRENT_TIMESTAMP, last_status=$3, last_message=$4 WHERE id=$1",
                )
                .bind(&wid)
                .bind(sent_total)
                .bind(st_label)
                .bind(format!("Sent {sent_total}, failed {failed_total}"))
                .execute(&state.pg)
                .await;
            }
        }
        let _ = sqlx::query("UPDATE telegram_watchers SET last_status='RETRYING', last_message='Listener disconnected, reconnecting' WHERE id=$1")
            .bind(&wid).execute(&state.pg).await;
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}
