use axum::{extract::{Path, State}, http::StatusCode, response::IntoResponse, Json};
use chrono::{Duration as ChronoDuration, NaiveDateTime, Utc};
use rand::Rng;
use serde_json::{json, Map, Value};
use sqlx::postgres::PgListener;
use sqlx::Row;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::Instant;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::features::telegram::sender::{
    enqueue_telegram_task, insert_telegram_log, prepare_interactive_reply_markup,
    prepare_interactive_reply_markup_with_parent, render_telegram_template,
    resolve_recipient_targets, send_telegram_message_with_markup, SendOutcome,
};
use crate::features::telegram::{execute_watcher_polling_cycle, row_to_watcher};
use crate::features::AppState;
use crate::infra::db_drivers;

fn is_valid_email(s: &str) -> bool {
    let t = s.trim();
    if t.is_empty() || t.len() > 250 || t.chars().any(char::is_whitespace) {
        return false;
    }
    let Some((local, domain)) = t.split_once('@') else {
        return false;
    };
    !local.is_empty()
        && !domain.is_empty()
        && !domain.contains('@')
        && domain.contains('.')
        && !domain.starts_with('.')
        && !domain.ends_with('.')
}

fn normalize_phone_id(raw: &str) -> String {
    let digits: String = raw.chars().filter(|c| c.is_ascii_digit()).collect();
    if let Some(rest) = digits.strip_prefix("08") {
        format!("628{rest}")
    } else {
        digits
    }
}

async fn send_tg_json(http: &reqwest::Client, bot_token: &str, method: &str, payload: &Value) {
    let _ = http
        .post(format!("https://api.telegram.org/bot{bot_token}/{method}"))
        .json(payload)
        .send()
        .await;
}

async fn handle_email_otp_request(
    state: &AppState,
    bot_id: &str,
    bot_name: &str,
    bot_token: &str,
    chat_id: &str,
    fname: &str,
    lname: &str,
    uname: &str,
    email_input: &str,
) {
    let esc = crate::features::core::notifications::escape_html;
    let lower_email = email_input.trim().to_lowercase();
    if !is_valid_email(&lower_email) {
        let reply = json!({
            "chat_id": chat_id,
            "text": "⚠️ Format email tidak valid. Silakan ketik alamat email yang benar (contoh: <code>nama@perusahaan.com</code>).",
            "parse_mode": "HTML"
        });
        send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
        return;
    }

    let now = Utc::now().naive_utc();
    let rl_row = sqlx::query(
        "SELECT email_otp_last_sent_at, email_otp_resend_count, email_otp_window_start FROM telegram_contacts WHERE bot_id = $1 AND chat_id = $2 LIMIT 1",
    )
    .bind(bot_id)
    .bind(chat_id)
    .fetch_optional(&state.pg)
    .await
    .ok()
    .flatten();

    let mut new_window_start = now;
    let mut new_resend_count = 1_i32;

    if let Some(r) = rl_row {
        if let Ok(Some(last_sent)) = r.try_get::<Option<NaiveDateTime>, _>("email_otp_last_sent_at") {
            let elapsed = (now - last_sent).num_seconds();
            if elapsed < 60 {
                let wait_sec = 60 - elapsed;
                let reply = json!({
                    "chat_id": chat_id,
                    "text": format!("⏳ Mohon tunggu <b>{wait_sec} detik</b> sebelum meminta kode OTP lagi."),
                    "parse_mode": "HTML"
                });
                send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
                return;
            }
        }
        if let Ok(Some(win_start)) = r.try_get::<Option<NaiveDateTime>, _>("email_otp_window_start") {
            let win_elapsed = (now - win_start).num_seconds();
            if win_elapsed < 3600 {
                let count = r.try_get::<Option<i32>, _>("email_otp_resend_count").ok().flatten().unwrap_or(0);
                if count >= 5 {
                    let wait_min = ((3600 - win_elapsed) + 59) / 60;
                    let reply = json!({
                        "chat_id": chat_id,
                        "text": format!("⚠️ Batas pengiriman ulang OTP tercapai (maksimal 5x per jam). Silakan coba lagi dalam <b>{wait_min} menit</b>."),
                        "parse_mode": "HTML"
                    });
                    send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
                    return;
                }
                new_window_start = win_start;
                new_resend_count = count + 1;
            }
        }
    }

    let otp_num: u32 = rand::thread_rng().gen_range(100_000..=999_999);
    let otp = format!("{otp_num:06}");
    let expires_at = now + ChronoDuration::hours(1);
    let cid_uuid = Uuid::new_v4().to_string();

    let _ = sqlx::query(
        r#"
        INSERT INTO telegram_contacts (
            id, bot_id, chat_id, email, email_verified, email_otp, email_otp_expires_at,
            email_otp_last_sent_at, email_otp_resend_count, email_otp_window_start,
            reg_state, first_name, last_name, username, is_active, updated_at
        )
        VALUES ($1,$2,$3,$4,FALSE,$5,$6,$7,$8,$9,'AWAITING_OTP',$10,$11,$12,TRUE,CURRENT_TIMESTAMP)
        ON CONFLICT (bot_id, chat_id) DO UPDATE SET
            email = EXCLUDED.email,
            email_verified = FALSE,
            email_otp = EXCLUDED.email_otp,
            email_otp_expires_at = EXCLUDED.email_otp_expires_at,
            email_otp_last_sent_at = EXCLUDED.email_otp_last_sent_at,
            email_otp_resend_count = EXCLUDED.email_otp_resend_count,
            email_otp_window_start = EXCLUDED.email_otp_window_start,
            reg_state = 'AWAITING_OTP',
            first_name = EXCLUDED.first_name,
            last_name = EXCLUDED.last_name,
            username = EXCLUDED.username,
            is_active = TRUE,
            updated_at = CURRENT_TIMESTAMP
        "#,
    )
    .bind(&cid_uuid)
    .bind(bot_id)
    .bind(chat_id)
    .bind(&lower_email)
    .bind(&otp)
    .bind(expires_at)
    .bind(now)
    .bind(new_resend_count)
    .bind(new_window_start)
    .bind(fname)
    .bind(lname)
    .bind(uname)
    .execute(&state.pg)
    .await;

    let (subj, html) = crate::infra::mailer::render_telegram_otp_email(
        bot_name,
        fname,
        &lower_email,
        &otp,
        "1 jam",
    );
    let cfg_c = state.config.clone();
    let to_c = lower_email.clone();
    tokio::spawn(async move {
        if let Err(e) = crate::infra::mailer::send_html_email(&cfg_c, &to_c, &subj, &html, None).await {
            tracing::warn!("Telegram OTP email failed for {to_c}: {e}");
        }
    });

    let reply = json!({
        "chat_id": chat_id,
        "text": format!(
            "📧 <b>Kode OTP Terkirim!</b>\nUntuk melanjutkan, Silakan ketik kode OTP 6 digit yang dikirim ke email : <code>{}</code>.\n\nKode berlaku selama <b>1 jam</b>.",
            esc(&lower_email)
        ),
        "parse_mode": "HTML",
        "reply_markup": {
            "inline_keyboard": [[
                { "text": "🔄 Kirim Ulang OTP", "callback_data": "resend_otp" }
            ]]
        }
    });
    send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
}

async fn handle_custom_command(
    state: &AppState,
    bot_id: &str,
    bot_token: &str,
    chat_id: &str,
    raw_cmd: &str,
) -> bool {
    let cmd_clean = raw_cmd
        .split_whitespace()
        .next()
        .unwrap_or("")
        .split('@')
        .next()
        .unwrap_or("");
    let cmd = crate::features::telegram::commands::normalize_command_name(cmd_clean);
    if cmd.is_empty() {
        return false;
    }

    let row_opt = sqlx::query(
        r#"
        SELECT c.id, c.watcher_id, c.connection_id, c.sql_query, c.template_message,
               c.allowed_chat_ids, w.connection_id AS watcher_conn_id
        FROM telegram_bot_commands c
        LEFT JOIN telegram_watchers w ON w.id = c.watcher_id
        WHERE c.bot_id = $1 AND LOWER(c.command) = $2 AND c.is_active = TRUE
        LIMIT 1
        "#,
    )
    .bind(bot_id)
    .bind(&cmd)
    .fetch_optional(&state.pg)
    .await
    .ok()
    .flatten();

    let Some(r) = row_opt else {
        return false;
    };

    let allowed_raw: Option<String> = r.try_get("allowed_chat_ids").ok().flatten();
    let allowed = crate::features::telegram::commands::parse_allowed_chat_ids(allowed_raw.as_deref());
    if !allowed.is_empty() && !allowed.iter().any(|a| a == chat_id) {
        send_tg_json(
            &state.http,
            bot_token,
            "sendMessage",
            &json!({
                "chat_id": chat_id,
                "text": "⛔ Anda tidak memiliki akses ke perintah ini."
            }),
        )
        .await;
        return true;
    }

    let conn_id = r
        .try_get::<Option<String>, _>("connection_id")
        .ok()
        .flatten()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            r.try_get::<Option<String>, _>("watcher_conn_id")
                .ok()
                .flatten()
                .filter(|s| !s.trim().is_empty())
        })
        .unwrap_or_default();

    if conn_id.is_empty() {
        send_tg_json(
            &state.http,
            bot_token,
            "sendMessage",
            &json!({
                "chat_id": chat_id,
                "text": "⚠️ Koneksi database belum dikonfigurasi untuk perintah ini."
            }),
        )
        .await;
        return true;
    }

    let spec = match db_drivers::load_conn_spec_by_id(&state.pg, &conn_id).await {
        Ok(s) => s,
        Err(e) => {
            send_tg_json(
                &state.http,
                bot_token,
                "sendMessage",
                &json!({
                    "chat_id": chat_id,
                    "text": format!("⚠️ Gagal memuat koneksi database: {e}")
                }),
            )
            .await;
            return true;
        }
    };

    let contact = sqlx::query(
        "SELECT email, phone_number FROM telegram_contacts WHERE bot_id = $1 AND chat_id = $2 LIMIT 1",
    )
    .bind(bot_id)
    .bind(chat_id)
    .fetch_optional(&state.pg)
    .await
    .ok()
    .flatten();
    let user_email = contact
        .as_ref()
        .and_then(|c| c.try_get::<Option<String>, _>("email").ok().flatten())
        .unwrap_or_default();
    let user_hp = contact
        .as_ref()
        .and_then(|c| c.try_get::<Option<String>, _>("phone_number").ok().flatten())
        .unwrap_or_default();

    let mut params: HashMap<String, Value> = HashMap::new();
    params.insert("chat_id".to_string(), Value::String(chat_id.to_string()));
    params.insert("user_email".to_string(), Value::String(user_email));
    params.insert("user_hp".to_string(), Value::String(user_hp));

    let sql_query: String = r.try_get("sql_query").unwrap_or_default();
    let tpl: String = r
        .try_get::<Option<String>, _>("template_message")
        .ok()
        .flatten()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "{{pesan}}".to_string());

    match db_drivers::execute_named_sql(&spec, &state.ssh, &sql_query, &params, false).await {
        Ok(res) => {
            if res.rows.is_empty() {
                send_tg_json(
                    &state.http,
                    bot_token,
                    "sendMessage",
                    &json!({
                        "chat_id": chat_id,
                        "text": format!("ℹ️ Tidak ada data untuk perintah /{cmd} saat ini.")
                    }),
                )
                .await;
            } else {
                for row_map in &res.rows {
                    let msg = render_telegram_template(&tpl, row_map);
                    let reply_markup = prepare_interactive_reply_markup(
                        &state.pg,
                        bot_id,
                        chat_id,
                        &msg,
                        row_map,
                        Some(&conn_id),
                    )
                    .await;
                    let _ = send_telegram_message_with_markup(
                        &state.http,
                        &state.tg_rate_limiter,
                        bot_token,
                        chat_id,
                        &msg,
                        reply_markup.as_ref(),
                        3,
                    )
                    .await;
                }
            }
        }
        Err(e) => {
            send_tg_json(
                &state.http,
                bot_token,
                "sendMessage",
                &json!({
                    "chat_id": chat_id,
                    "text": format!("⚠️ Gagal menjalankan query /{cmd}: {e}")
                }),
            )
            .await;
        }
    }
    true
}

async fn get_contact_lang(pg: &sqlx::PgPool, bot_id: &str, chat_id: &str) -> String {
    sqlx::query_scalar::<_, Option<String>>(
        "SELECT language FROM telegram_contacts WHERE bot_id = $1 AND chat_id = $2 LIMIT 1",
    )
    .bind(bot_id)
    .bind(chat_id)
    .fetch_optional(pg)
    .await
    .ok()
    .flatten()
    .flatten()
    .filter(|s| s == "en" || s == "id")
    .unwrap_or_else(|| "id".to_string())
}

async fn build_setting_message(
    pg: &sqlx::PgPool,
    bot_id: &str,
    chat_id: &str,
    bot_name: &str,
) -> (String, Value) {
    let esc = crate::features::core::notifications::escape_html;
    let row = sqlx::query(
        "SELECT email, COALESCE(email_verified, FALSE) AS email_verified, phone_number, COALESCE(is_active, TRUE) AS is_active, COALESCE(language, 'id') AS language FROM telegram_contacts WHERE bot_id = $1 AND chat_id = $2 LIMIT 1",
    )
    .bind(bot_id)
    .bind(chat_id)
    .fetch_optional(pg)
    .await
    .ok()
    .flatten();

    let lang = row
        .as_ref()
        .and_then(|r| r.try_get::<String, _>("language").ok())
        .unwrap_or_else(|| "id".into());
    let is_en = lang == "en";
    let email = row
        .as_ref()
        .and_then(|r| r.try_get::<Option<String>, _>("email").ok().flatten())
        .filter(|s| !s.trim().is_empty());
    let verified = row
        .as_ref()
        .and_then(|r| r.try_get::<bool, _>("email_verified").ok())
        .unwrap_or(false);
    let phone = row
        .as_ref()
        .and_then(|r| r.try_get::<Option<String>, _>("phone_number").ok().flatten())
        .filter(|s| !s.trim().is_empty());
    let active = row
        .as_ref()
        .and_then(|r| r.try_get::<bool, _>("is_active").ok())
        .unwrap_or(true);

    let email_str = match (email, verified) {
        (Some(e), true) => format!("<code>{}</code> (✅)", esc(&e)),
        (Some(e), false) => format!("<code>{}</code> (⏳ Pending OTP)", esc(&e)),
        (None, _) => if is_en { "Not set".into() } else { "Belum diatur".into() },
    };
    let phone_str = phone.map(|p| format!("<code>{}</code>", esc(&p))).unwrap_or_else(|| "-".into());
    let status_str = if active {
        if is_en { "🔔 Active" } else { "🔔 Aktif" }
    } else {
        if is_en { "🔕 Muted" } else { "🔕 Dijeda (Mute)" }
    };
    let lang_str = if is_en { "🇺🇸 English" } else { "🇮🇩 Indonesia" };

    let text = if is_en {
        format!(
            "⚙️ <b>Notification Settings — {}</b>\n\n• Status: <b>{status_str}</b>\n• Email: {email_str}\n• Phone: {phone_str}\n• Chat ID: <code>{chat_id}</code>\n• Language: <b>{lang_str}</b>",
            esc(bot_name)
        )
    } else {
        format!(
            "⚙️ <b>Pengaturan Notifikasi — {}</b>\n\n• Status: <b>{status_str}</b>\n• Email: {email_str}\n• No. HP: {phone_str}\n• Chat ID: <code>{chat_id}</code>\n• Bahasa: <b>{lang_str}</b>",
            esc(bot_name)
        )
    };

    let toggle_label = if active {
        if is_en { "🔕 Mute Notifications" } else { "🔕 Jeda Notifikasi (Mute)" }
    } else {
        if is_en { "🔔 Resume Notifications" } else { "🔔 Aktifkan Notifikasi" }
    };
    let markup = json!({
        "inline_keyboard": [
            [{ "text": toggle_label, "callback_data": "toggle_active" }],
            [
                { "text": if is_en { "📧 Change Email" } else { "📧 Ganti Email" }, "callback_data": "change_email" },
                { "text": if is_en { "📱 Update Phone" } else { "📱 Perbarui No. HP" }, "callback_data": "share_contact_yes" }
            ],
            [
                { "text": if is_en { "🌐 Language" } else { "🌐 Bahasa" }, "callback_data": "open_language" },
                { "text": if is_en { "🗑 Unregister" } else { "🗑 Unregister" }, "callback_data": "ask_unregister" }
            ]
        ]
    });
    (text, markup)
}

async fn handle_interactive_callback(
    state: &AppState,
    bot_token: &str,
    bot_id: &str,
    chat_id: &str,
    msg_id: i64,
    data: &str,
) {
    let lang = get_contact_lang(&state.pg, bot_id, chat_id).await;
    let back_label = if lang == "en" { "⬅️ Back to Recap" } else { "⬅️ Kembali ke Rekap" };

    if let Some(token) = data.strip_prefix("b:") {
        let row = sqlx::query("SELECT recap_text, reply_markup_json FROM telegram_interactive_messages WHERE id = $1 LIMIT 1")
            .bind(token)
            .fetch_optional(&state.pg)
            .await
            .ok()
            .flatten();
        if let Some(r) = row {
            let recap: String = r.try_get("recap_text").unwrap_or_default();
            let rm_str: String = r.try_get("reply_markup_json").unwrap_or_default();
            let rm: Value = serde_json::from_str(&rm_str).unwrap_or(json!({}));
            let payload = json!({
                "chat_id": chat_id,
                "message_id": msg_id,
                "text": recap,
                "parse_mode": "HTML",
                "reply_markup": rm
            });
            send_tg_json(&state.http, bot_token, "editMessageText", &payload).await;
        }
        return;
    }

    let (confirmed, rest_opt) = if let Some(r) = data.strip_prefix("c:") {
        (true, Some(r))
    } else if let Some(r) = data.strip_prefix("d:") {
        (false, Some(r))
    } else {
        (false, None)
    };

    if let Some(rest) = rest_opt {
        let Some((token, idx_key)) = rest.split_once(':') else { return };
        let row = sqlx::query("SELECT button_details_json, connection_id FROM telegram_interactive_messages WHERE id = $1 LIMIT 1")
            .bind(token)
            .fetch_optional(&state.pg)
            .await
            .ok()
            .flatten();
        if let Some(r) = row {
            let details_str: String = r.try_get("button_details_json").unwrap_or_default();
            let default_conn_id: Option<String> = r.try_get("connection_id").ok().flatten();
            let details: Value = serde_json::from_str(&details_str).unwrap_or(json!({}));
            let back_markup = json!({
                "inline_keyboard": [[{ "text": back_label, "callback_data": format!("b:{token}") }]]
            });

            // Dynamic action_sql execution (UPDATE / INSERT / DELETE / SELECT live)
            if let Some(Value::Object(obj)) = details.get(idx_key) {
                if let Some(action_sql) = obj
                    .get("action_sql")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let allowed_raw = obj.get("allowed_chat_ids").and_then(|v| v.as_str());
                    let allowed = crate::features::telegram::commands::parse_allowed_chat_ids(allowed_raw);
                    if !allowed.is_empty() && !allowed.iter().any(|a| a == chat_id) {
                        send_tg_json(
                            &state.http,
                            bot_token,
                            "editMessageText",
                            &json!({
                                "chat_id": chat_id,
                                "message_id": msg_id,
                                "text": "⛔ Anda tidak memiliki akses untuk menjalankan aksi ini.",
                                "parse_mode": "HTML",
                                "reply_markup": back_markup
                            }),
                        )
                        .await;
                        return;
                    }

                    if !confirmed {
                        if let Some(confirm_text) = obj
                            .get("confirm_text")
                            .and_then(|v| v.as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            send_tg_json(
                                &state.http,
                                bot_token,
                                "editMessageText",
                                &json!({
                                    "chat_id": chat_id,
                                    "message_id": msg_id,
                                    "text": confirm_text,
                                    "parse_mode": "HTML",
                                    "reply_markup": {
                                        "inline_keyboard": [[
                                            { "text": "✅ Ya, Lanjutkan", "callback_data": format!("c:{token}:{idx_key}") },
                                            { "text": "❌ Batal", "callback_data": format!("b:{token}") }
                                        ]]
                                    }
                                }),
                            )
                            .await;
                            return;
                        }
                    }

                    let conn_id = obj
                        .get("connection_id")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .or(default_conn_id)
                        .unwrap_or_default();

                    if conn_id.is_empty() {
                        send_tg_json(
                            &state.http,
                            bot_token,
                            "editMessageText",
                            &json!({
                                "chat_id": chat_id,
                                "message_id": msg_id,
                                "text": "⚠️ Koneksi database tidak ditemukan untuk aksi ini.",
                                "parse_mode": "HTML",
                                "reply_markup": back_markup
                            }),
                        )
                        .await;
                        return;
                    }

                    let spec = match db_drivers::load_conn_spec_by_id(&state.pg, &conn_id).await {
                        Ok(s) => s,
                        Err(e) => {
                            send_tg_json(
                                &state.http,
                                bot_token,
                                "editMessageText",
                                &json!({
                                    "chat_id": chat_id,
                                    "message_id": msg_id,
                                    "text": format!("⚠️ Gagal memuat koneksi database: {e}"),
                                    "parse_mode": "HTML",
                                    "reply_markup": back_markup
                                }),
                            )
                            .await;
                            return;
                        }
                    };

                    let contact = sqlx::query(
                        "SELECT email, phone_number FROM telegram_contacts WHERE bot_id = $1 AND chat_id = $2 LIMIT 1",
                    )
                    .bind(bot_id)
                    .bind(chat_id)
                    .fetch_optional(&state.pg)
                    .await
                    .ok()
                    .flatten();
                    let user_email = contact
                        .as_ref()
                        .and_then(|c| c.try_get::<Option<String>, _>("email").ok().flatten())
                        .unwrap_or_default();
                    let user_hp = contact
                        .as_ref()
                        .and_then(|c| c.try_get::<Option<String>, _>("phone_number").ok().flatten())
                        .unwrap_or_default();

                    let mut params: HashMap<String, Value> = HashMap::new();
                    if let Some(Value::Object(p_obj)) = obj.get("params") {
                        for (k, v) in p_obj {
                            params.insert(k.clone(), v.clone());
                        }
                    }
                    params.insert("chat_id".to_string(), Value::String(chat_id.to_string()));
                    params.insert("user_email".to_string(), Value::String(user_email));
                    params.insert("user_hp".to_string(), Value::String(user_hp));

                    let upper_sql = action_sql.to_ascii_uppercase();
                    let is_read = upper_sql.starts_with("SELECT")
                        || upper_sql.starts_with("WITH")
                        || upper_sql.contains("RETURNING");
                    let empty_text = obj
                        .get("empty_text")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.trim().is_empty());
                    let success_text = obj
                        .get("success_text")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.trim().is_empty());

                    match db_drivers::execute_named_sql(&spec, &state.ssh, action_sql, &params, !is_read).await {
                        Ok(res) => {
                            if is_read {
                                if res.rows.is_empty() {
                                    let txt = empty_text.unwrap_or("ℹ️ Tidak ada data yang ditemukan.");
                                    send_tg_json(
                                        &state.http,
                                        bot_token,
                                        "editMessageText",
                                        &json!({
                                            "chat_id": chat_id,
                                            "message_id": msg_id,
                                            "text": txt,
                                            "parse_mode": "HTML",
                                            "reply_markup": back_markup
                                        }),
                                    )
                                    .await;
                                } else {
                                    let first = &res.rows[0];
                                    let rendered = first
                                        .get("pesan")
                                        .map(db_drivers::json_scalar_to_string)
                                        .filter(|s| !s.trim().is_empty())
                                        .or_else(|| success_text.map(str::to_string))
                                        .unwrap_or_else(|| "✅ Aksi berhasil dijalankan.".to_string());
                                    let new_rm = prepare_interactive_reply_markup_with_parent(
                                        &state.pg,
                                        bot_id,
                                        chat_id,
                                        &rendered,
                                        first,
                                        Some(&conn_id),
                                        Some(token),
                                    )
                                    .await
                                    .unwrap_or_else(|| json!({ "inline_keyboard": [] }));
                                    if rendered.len() <= 3900 {
                                        send_tg_json(
                                            &state.http,
                                            bot_token,
                                            "editMessageText",
                                            &json!({
                                                "chat_id": chat_id,
                                                "message_id": msg_id,
                                                "text": rendered,
                                                "parse_mode": "HTML",
                                                "reply_markup": new_rm
                                            }),
                                        )
                                        .await;
                                    } else {
                                        let _ = send_telegram_message_with_markup(
                                            &state.http,
                                            &state.tg_rate_limiter,
                                            bot_token,
                                            chat_id,
                                            &rendered,
                                            Some(&new_rm),
                                            3,
                                        )
                                        .await;
                                    }
                                }
                            } else {
                                let affected = res
                                    .rows
                                    .first()
                                    .and_then(|r| r.get("rowsAffected"))
                                    .and_then(|v| v.as_i64())
                                    .unwrap_or(0);
                                let txt = if affected == 0 {
                                    empty_text
                                        .map(str::to_string)
                                        .unwrap_or_else(|| "ℹ️ Tidak ada baris yang diperbarui.".to_string())
                                } else {
                                    success_text
                                        .map(|s| s.replace("{{rows_affected}}", &affected.to_string()))
                                        .unwrap_or_else(|| format!("✅ Berhasil dieksekusi ({affected} baris diperbarui)."))
                                };
                                send_tg_json(
                                    &state.http,
                                    bot_token,
                                    "editMessageText",
                                    &json!({
                                        "chat_id": chat_id,
                                        "message_id": msg_id,
                                        "text": txt,
                                        "parse_mode": "HTML",
                                        "reply_markup": back_markup
                                    }),
                                )
                                .await;
                            }
                        }
                        Err(e) => {
                            send_tg_json(
                                &state.http,
                                bot_token,
                                "editMessageText",
                                &json!({
                                    "chat_id": chat_id,
                                    "message_id": msg_id,
                                    "text": format!("⚠️ Gagal menjalankan aksi: {e}"),
                                    "parse_mode": "HTML",
                                    "reply_markup": back_markup
                                }),
                            )
                            .await;
                        }
                    }
                    return;
                }
            }
            let (multi_msgs, detail_text, target_markup) = match details.get(idx_key) {
                Some(Value::Object(obj)) => {
                    let rm = obj.get("reply_markup").cloned().unwrap_or_else(|| back_markup.clone());
                    let msgs: Vec<&str> = obj
                        .get("messages")
                        .and_then(|v| v.as_array())
                        .map(|arr| {
                            arr.iter()
                                .filter_map(|v| v.as_str())
                                .filter(|s| !s.trim().is_empty())
                                .collect()
                        })
                        .unwrap_or_default();
                    if msgs.len() > 1 {
                        (Some(msgs), "", rm)
                    } else if msgs.len() == 1 {
                        (None, msgs[0], rm)
                    } else {
                        let txt = obj.get("text").and_then(|v| v.as_str()).unwrap_or("ℹ️ Detail tidak ditemukan.");
                        (None, txt, rm)
                    }
                }
                Some(Value::String(s)) => (None, s.as_str(), back_markup),
                _ => (None, "ℹ️ Detail tidak ditemukan.", back_markup),
            };
            if let Some(msgs) = multi_msgs {
                let last_idx = msgs.len().saturating_sub(1);
                for (i, m) in msgs.iter().enumerate() {
                    let rm = if i == last_idx { Some(&target_markup) } else { None };
                    let _ = send_telegram_message_with_markup(
                        &state.http,
                        &state.tg_rate_limiter,
                        bot_token,
                        chat_id,
                        m,
                        rm,
                        3,
                    )
                    .await;
                }
            } else if detail_text.len() <= 3900 {
                let payload = json!({
                    "chat_id": chat_id,
                    "message_id": msg_id,
                    "text": detail_text,
                    "parse_mode": "HTML",
                    "reply_markup": target_markup
                });
                send_tg_json(&state.http, bot_token, "editMessageText", &payload).await;
            } else {
                let _ = send_telegram_message_with_markup(
                    &state.http,
                    &state.tg_rate_limiter,
                    bot_token,
                    chat_id,
                    detail_text,
                    Some(&target_markup),
                    3,
                )
                .await;
            }
        }
    }
}

static WEBHOOK_SEEN: OnceLock<Arc<Mutex<HashSet<String>>>> = OnceLock::new();

fn webhook_seen_cache() -> Arc<Mutex<HashSet<String>>> {
    WEBHOOK_SEEN
        .get_or_init(|| Arc::new(Mutex::new(HashSet::new())))
        .clone()
}

async fn mark_seen(seen: &Arc<Mutex<HashSet<String>>>, key: String) -> bool {
    let mut g = seen.lock().await;
    if g.len() > 4000 {
        g.clear();
    }
    g.insert(key)
}

pub async fn telegram_webhook_handler(
    State(state): State<AppState>,
    Path(bot_id): Path<String>,
    Json(upd): Json<Value>,
) -> impl IntoResponse {
    let row = sqlx::query(
        "SELECT name, bot_token, is_polling_active FROM telegram_bot_configs WHERE id = $1 LIMIT 1",
    )
    .bind(&bot_id)
    .fetch_optional(&state.pg)
    .await
    .ok()
    .flatten();

    let Some(b) = row else {
        return (StatusCode::OK, Json(json!({ "ok": true }))).into_response();
    };
    let active: bool = b.try_get("is_polling_active").unwrap_or(true);
    if !active {
        return (StatusCode::OK, Json(json!({ "ok": true }))).into_response();
    }
    let bot_name: String = b
        .try_get::<Option<String>, _>("name")
        .ok()
        .flatten()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "Darkosync".into());
    let bot_token: String = b.try_get("bot_token").unwrap_or_default();
    if bot_token.trim().is_empty() {
        return (StatusCode::OK, Json(json!({ "ok": true }))).into_response();
    }

    let seen = webhook_seen_cache();
    tokio::spawn(async move {
        process_telegram_update(&state, &bot_id, &bot_name, &bot_token, &upd, &seen).await;
    });

    (StatusCode::OK, Json(json!({ "ok": true }))).into_response()
}

async fn process_telegram_update(
    state: &AppState,
    bot_id: &str,
    bot_name: &str,
    bot_token: &str,
    upd: &Value,
    seen: &Arc<Mutex<HashSet<String>>>,
) {
    // Handle inline button callbacks
    if upd["callback_query"].is_object() {
        let cq = &upd["callback_query"];
        let cq_id = cq["id"].as_str().unwrap_or("");
        let data = cq["data"].as_str().unwrap_or("");
        let chat_id = cq["message"]["chat"]["id"].as_i64().map(|n| n.to_string()).unwrap_or_default();
        let cq_msg_id = cq["message"]["message_id"].as_i64().unwrap_or(0);
        let dedup = format!("{bot_id}:cq:{cq_id}");
        if !cq_id.is_empty() && mark_seen(seen, dedup).await && !chat_id.is_empty() {
            send_tg_json(&state.http, bot_token, "answerCallbackQuery", &json!({ "callback_query_id": cq_id })).await;
            if data.starts_with("d:") || data.starts_with("b:") || data.starts_with("c:") {
                handle_interactive_callback(state, bot_token, bot_id, &chat_id, cq_msg_id, data).await;
                return;
            }
            match data {
                "resend_otp" => {
                    let _ = sqlx::query(
                        "UPDATE telegram_contacts SET reg_state = 'AWAITING_RESEND_EMAIL', updated_at = CURRENT_TIMESTAMP WHERE bot_id = $1 AND chat_id = $2",
                    )
                    .bind(bot_id)
                    .bind(&chat_id)
                    .execute(&state.pg)
                    .await;
                    let reply = json!({
                        "chat_id": chat_id,
                        "text": "🔄 <b>Kirim Ulang Kode OTP</b>\nSilakan ketik ulang alamat <b>email</b> Anda untuk menerima kode OTP baru:",
                        "parse_mode": "HTML"
                    });
                    send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
                }
                "change_email" => {
                    let _ = sqlx::query(
                        "UPDATE telegram_contacts SET reg_state = 'AWAITING_EMAIL', updated_at = CURRENT_TIMESTAMP WHERE bot_id = $1 AND chat_id = $2",
                    )
                    .bind(bot_id)
                    .bind(&chat_id)
                    .execute(&state.pg)
                    .await;
                    let reply = json!({
                        "chat_id": chat_id,
                        "text": "📧 Silakan ketik alamat <b>email</b> baru Anda:",
                        "parse_mode": "HTML"
                    });
                    send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
                }
                "share_contact_yes" => {
                    let reply = json!({
                        "chat_id": chat_id,
                        "text": "📱 Silakan tekan tombol di bawah untuk membagikan nomor HP Anda:",
                        "parse_mode": "HTML",
                        "reply_markup": {
                            "keyboard": [[{ "text": "📱 Bagikan Nomor HP Saya", "request_contact": true }]],
                            "resize_keyboard": true,
                            "one_time_keyboard": true
                        }
                    });
                    send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
                }
                "share_contact_no" => {
                    let reply = json!({
                        "chat_id": chat_id,
                        "text": "👍 Baik, akun Telegram Anda tetap terverifikasi menggunakan email tanpa nomor HP.",
                        "parse_mode": "HTML",
                        "reply_markup": { "remove_keyboard": true }
                    });
                    send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
                }
                "toggle_active" => {
                    let _ = sqlx::query(
                        "UPDATE telegram_contacts SET is_active = NOT COALESCE(is_active, TRUE), updated_at = CURRENT_TIMESTAMP WHERE bot_id = $1 AND chat_id = $2",
                    )
                    .bind(bot_id)
                    .bind(&chat_id)
                    .execute(&state.pg)
                    .await;
                    let (txt, mk) = build_setting_message(&state.pg, bot_id, &chat_id, bot_name).await;
                    let payload = json!({
                        "chat_id": chat_id,
                        "message_id": cq_msg_id,
                        "text": txt,
                        "parse_mode": "HTML",
                        "reply_markup": mk
                    });
                    send_tg_json(&state.http, bot_token, "editMessageText", &payload).await;
                }
                "open_language" => {
                    let payload = json!({
                        "chat_id": chat_id,
                        "message_id": cq_msg_id,
                        "text": "🌐 <b>Pilih Bahasa / Choose Language</b>",
                        "parse_mode": "HTML",
                        "reply_markup": {
                            "inline_keyboard": [[
                                { "text": "🇮🇩 Bahasa Indonesia", "callback_data": "set_lang_id" },
                                { "text": "🇺🇸 English", "callback_data": "set_lang_en" }
                            ]]
                        }
                    });
                    send_tg_json(&state.http, bot_token, "editMessageText", &payload).await;
                }
                "set_lang_id" | "set_lang_en" => {
                    let new_lang = if data == "set_lang_en" { "en" } else { "id" };
                    let _ = sqlx::query(
                        "UPDATE telegram_contacts SET language = $3, updated_at = CURRENT_TIMESTAMP WHERE bot_id = $1 AND chat_id = $2",
                    )
                    .bind(bot_id)
                    .bind(&chat_id)
                    .bind(new_lang)
                    .execute(&state.pg)
                    .await;
                    let msg_txt = if new_lang == "en" {
                        "✅ Language has been set to <b>English</b>."
                    } else {
                        "✅ Bahasa telah diubah ke <b>Bahasa Indonesia</b>."
                    };
                    let payload = json!({
                        "chat_id": chat_id,
                        "message_id": cq_msg_id,
                        "text": msg_txt,
                        "parse_mode": "HTML"
                    });
                    send_tg_json(&state.http, bot_token, "editMessageText", &payload).await;
                }
                "ask_unregister" => {
                    let lang = get_contact_lang(&state.pg, bot_id, &chat_id).await;
                    let payload = json!({
                        "chat_id": chat_id,
                        "message_id": cq_msg_id,
                        "text": if lang == "en" {
                            "⚠️ <b>Confirm Unregister</b>\nAre you sure you want to unregister and stop receiving notifications from this bot?"
                        } else {
                            "⚠️ <b>Konfirmasi Unregister</b>\nApakah Anda yakin ingin menghapus registrasi dan berhenti menerima notifikasi dari bot ini?"
                        },
                        "parse_mode": "HTML",
                        "reply_markup": {
                            "inline_keyboard": [[
                                { "text": if lang == "en" { "✅ Yes, Unregister" } else { "✅ Ya, Hapus" }, "callback_data": "confirm_unregister" },
                                { "text": if lang == "en" { "❌ Cancel" } else { "❌ Batal" }, "callback_data": "cancel_unregister" }
                            ]]
                        }
                    });
                    send_tg_json(&state.http, bot_token, "editMessageText", &payload).await;
                }
                "confirm_unregister" => {
                    let lang = get_contact_lang(&state.pg, bot_id, &chat_id).await;
                    let _ = sqlx::query(
                        "UPDATE telegram_contacts SET is_active = FALSE, email_verified = FALSE, email = NULL, phone_number = NULL, reg_state = NULL, updated_at = CURRENT_TIMESTAMP WHERE bot_id = $1 AND chat_id = $2",
                    )
                    .bind(bot_id)
                    .bind(&chat_id)
                    .execute(&state.pg)
                    .await;
                    let payload = json!({
                        "chat_id": chat_id,
                        "message_id": cq_msg_id,
                        "text": if lang == "en" {
                            "👋 <b>Unregistered.</b>\nYour account has been deactivated. Send /start anytime to register again."
                        } else {
                            "👋 <b>Registrasi Dihapus.</b>\nAkun Anda telah dinonaktifkan. Ketik /start kapan saja jika ingin mendaftar kembali."
                        },
                        "parse_mode": "HTML"
                    });
                    send_tg_json(&state.http, bot_token, "editMessageText", &payload).await;
                }
                "cancel_unregister" => {
                    let lang = get_contact_lang(&state.pg, bot_id, &chat_id).await;
                    let payload = json!({
                        "chat_id": chat_id,
                        "message_id": cq_msg_id,
                        "text": if lang == "en" { "👍 Cancelled. Your notification registration remains active." } else { "👍 Dibatalkan. Registrasi notifikasi Anda tetap aktif." },
                        "parse_mode": "HTML"
                    });
                    send_tg_json(&state.http, bot_token, "editMessageText", &payload).await;
                }
                _ => {}
            }
        }
        return;
    }

    let msg = &upd["message"];
    if !msg.is_object() {
        return;
    }
    let msg_id = msg["message_id"].as_i64().unwrap_or(0);
    let chat_id = msg["chat"]["id"].as_i64().map(|n| n.to_string()).unwrap_or_default();
    if chat_id.is_empty() {
        return;
    }
    let dedup = format!("{bot_id}:{chat_id}:{msg_id}");
    if !mark_seen(seen, dedup).await {
        return;
    }

    let fname = msg["from"]["first_name"].as_str().unwrap_or("");
    let lname = msg["from"]["last_name"].as_str().unwrap_or("");
    let uname = msg["from"]["username"].as_str().unwrap_or("");
    let text = msg["text"].as_str().unwrap_or("").trim();
    let esc = crate::features::core::notifications::escape_html;

    // 1. Contact shared via Telegram button (optional step after verified)
    if let Some(raw_phone) = msg["contact"]["phone_number"].as_str() {
        let phone = normalize_phone_id(raw_phone);
        if !phone.is_empty() {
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
            .bind(bot_id)
            .bind(&chat_id)
            .bind(&phone)
            .bind(fname)
            .bind(lname)
            .bind(uname)
            .execute(&state.pg)
            .await;

            let reply = json!({
                "chat_id": chat_id,
                "text": format!("✅ <b>Nomor HP Berhasil Disimpan!</b>\nNomor <code>{phone}</code> berhasil ditautkan ke <b>{}</b>.", esc(bot_name)),
                "parse_mode": "HTML",
                "reply_markup": { "remove_keyboard": true }
            });
            send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
        }
        return;
    }

    // 2. /start command
    if text.starts_with("/start") {
        let existing = sqlx::query(
            "SELECT email, COALESCE(email_verified, FALSE) AS email_verified, phone_number FROM telegram_contacts WHERE bot_id = $1 AND chat_id = $2 LIMIT 1",
        )
        .bind(bot_id)
        .bind(&chat_id)
        .fetch_optional(&state.pg)
        .await
        .ok()
        .flatten();

        let is_verified = existing
            .as_ref()
            .and_then(|r| r.try_get::<bool, _>("email_verified").ok())
            .unwrap_or(false);
        let existing_email = existing
            .as_ref()
            .and_then(|r| r.try_get::<Option<String>, _>("email").ok().flatten())
            .filter(|s| !s.trim().is_empty());

        if is_verified {
            if let Some(em) = existing_email {
                let greet_name = if fname.trim().is_empty() { "Anda".to_string() } else { esc(fname.trim()) };
                let phone_line = existing
                    .as_ref()
                    .and_then(|r| r.try_get::<Option<String>, _>("phone_number").ok().flatten())
                    .filter(|s| !s.trim().is_empty())
                    .map(|p| format!("\n📱 Nomor HP: <code>{}</code>", esc(&p)))
                    .unwrap_or_default();
                let reply = json!({
                    "chat_id": chat_id,
                    "text": format!(
                        "✅ <b>Akun Anda Sudah Terverifikasi!</b>\nHalo <b>{greet_name}</b>, akun Telegram Anda sudah terhubung ke <b>{}</b>.\n📧 Email: <code>{}</code>{phone_line}",
                        esc(bot_name),
                        esc(&em)
                    ),
                    "parse_mode": "HTML",
                    "reply_markup": {
                        "inline_keyboard": [
                            [{ "text": "📱 Bagikan / Perbarui Nomor HP", "callback_data": "share_contact_yes" }],
                            [{ "text": "📧 Ganti Email", "callback_data": "change_email" }]
                        ]
                    }
                });
                send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
                return;
            }
        }

        let cid_uuid = Uuid::new_v4().to_string();
        let _ = sqlx::query(
            r#"
            INSERT INTO telegram_contacts (id, bot_id, chat_id, reg_state, first_name, last_name, username, is_active)
            VALUES ($1,$2,$3,'AWAITING_EMAIL',$4,$5,$6,TRUE)
            ON CONFLICT (bot_id, chat_id) DO UPDATE SET
                reg_state = 'AWAITING_EMAIL',
                first_name = EXCLUDED.first_name,
                last_name = EXCLUDED.last_name,
                username = EXCLUDED.username,
                updated_at = CURRENT_TIMESTAMP
            "#,
        )
        .bind(&cid_uuid)
        .bind(bot_id)
        .bind(&chat_id)
        .bind(fname)
        .bind(lname)
        .bind(uname)
        .execute(&state.pg)
        .await;

        let reply = json!({
            "chat_id": chat_id,
            "text": format!(
                "👋 <b>Selamat Datang di {}!</b>\n\nUntuk memulai, Silahkan Ketik email Anda yang terdaftar di perusahaan\n\nContoh: <code>email@domain.com</code>\n\nKetik /cancel untuk membatalkan.",
                esc(bot_name)
            ),
            "parse_mode": "HTML",
            "reply_markup": { "remove_keyboard": true }
        });
        send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
        return;
    }

    // 3. /cancel, /resend, /setting, /language (/languange), /unregister, /help commands
    if text.starts_with("/cancel") {
        let _ = sqlx::query(
            "UPDATE telegram_contacts SET reg_state = NULL, updated_at = CURRENT_TIMESTAMP WHERE bot_id = $1 AND chat_id = $2",
        )
        .bind(bot_id)
        .bind(&chat_id)
        .execute(&state.pg)
        .await;
        let reply = json!({
            "chat_id": chat_id,
            "text": "❌ Proses dibatalkan. Ketik /start kapan saja untuk memulai kembali.",
            "parse_mode": "HTML",
            "reply_markup": { "remove_keyboard": true }
        });
        send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
        return;
    }

    if text.starts_with("/resend") {
        let _ = sqlx::query(
            "UPDATE telegram_contacts SET reg_state = 'AWAITING_RESEND_EMAIL', updated_at = CURRENT_TIMESTAMP WHERE bot_id = $1 AND chat_id = $2",
        )
        .bind(bot_id)
        .bind(&chat_id)
        .execute(&state.pg)
        .await;
        let reply = json!({
            "chat_id": chat_id,
            "text": "🔄 <b>Kirim Ulang Kode OTP</b>\nSilakan ketik ulang alamat <b>email</b> Anda untuk menerima kode OTP baru:",
            "parse_mode": "HTML"
        });
        send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
        return;
    }

    if text.starts_with("/setting") {
        let (txt, mk) = build_setting_message(&state.pg, bot_id, &chat_id, bot_name).await;
        let reply = json!({
            "chat_id": chat_id,
            "text": txt,
            "parse_mode": "HTML",
            "reply_markup": mk
        });
        send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
        return;
    }

    if text.starts_with("/language") || text.starts_with("/languange") {
        let reply = json!({
            "chat_id": chat_id,
            "text": "🌐 <b>Pilih Bahasa / Choose Language</b>",
            "parse_mode": "HTML",
            "reply_markup": {
                "inline_keyboard": [[
                    { "text": "🇮🇩 Bahasa Indonesia", "callback_data": "set_lang_id" },
                    { "text": "🇺🇸 English", "callback_data": "set_lang_en" }
                ]]
            }
        });
        send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
        return;
    }

    if text.starts_with("/unregister") {
        let lang = get_contact_lang(&state.pg, bot_id, &chat_id).await;
        let reply = json!({
            "chat_id": chat_id,
            "text": if lang == "en" {
                "⚠️ <b>Confirm Unregister</b>\nAre you sure you want to unregister and stop receiving notifications from this bot?"
            } else {
                "⚠️ <b>Konfirmasi Unregister</b>\nApakah Anda yakin ingin menghapus registrasi dan berhenti menerima notifikasi dari bot ini?"
            },
            "parse_mode": "HTML",
            "reply_markup": {
                "inline_keyboard": [[
                    { "text": if lang == "en" { "✅ Yes, Unregister" } else { "✅ Ya, Hapus" }, "callback_data": "confirm_unregister" },
                    { "text": if lang == "en" { "❌ Cancel" } else { "❌ Batal" }, "callback_data": "cancel_unregister" }
                ]]
            }
        });
        send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
        return;
    }

    if text.starts_with("/help") {
        let lang = get_contact_lang(&state.pg, bot_id, &chat_id).await;
        let help_text = if lang == "en" {
            format!(
                "❓ <b>Bot Help — {}</b>\n\nAvailable commands:\n• /start — Register & verify email OTP / check account\n• /setting — Manage notifications, email, phone & language\n• /language — Choose bot language (ID / EN)\n• /unregister — Deactivate / remove notification registration\n• /resend — Resend email verification OTP\n• /help — Show this help message\n\nYour Chat ID: <code>{chat_id}</code>",
                esc(bot_name)
            )
        } else {
            format!(
                "❓ <b>Panduan Bot — {}</b>\n\nDaftar perintah yang tersedia:\n• /start — Daftar & verifikasi email OTP / cek info akun\n• /setting — Pengaturan notifikasi, email, nomor HP & bahasa\n• /language — Pilih bahasa bot (Indonesia / English)\n• /unregister — Nonaktifkan / hapus registrasi notifikasi\n• /resend — Kirim ulang kode OTP verifikasi email\n• /help — Tampilkan panduan ini\n\nChat ID Anda: <code>{chat_id}</code>",
                esc(bot_name)
            )
        };
        let reply = json!({
            "chat_id": chat_id,
            "text": help_text,
            "parse_mode": "HTML"
        });
        send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
        return;
    }

    // 3b. Custom slash commands per-bot / per-watcher
    if text.starts_with('/') {
        if handle_custom_command(state, bot_id, bot_token, &chat_id, text).await {
            return;
        }
    }

    if text.is_empty() {
        return;
    }

    // 4. State-based text handling (AWAITING_EMAIL / AWAITING_RESEND_EMAIL / AWAITING_OTP)
    let state_row = sqlx::query(
        "SELECT reg_state, email, email_otp, email_otp_expires_at FROM telegram_contacts WHERE bot_id = $1 AND chat_id = $2 LIMIT 1",
    )
    .bind(bot_id)
    .bind(&chat_id)
    .fetch_optional(&state.pg)
    .await
    .ok()
    .flatten();

    let reg_state = state_row
        .as_ref()
        .and_then(|r| r.try_get::<Option<String>, _>("reg_state").ok().flatten())
        .unwrap_or_default();

    if reg_state == "AWAITING_EMAIL" || reg_state == "AWAITING_RESEND_EMAIL" {
        handle_email_otp_request(
            state,
            bot_id,
            bot_name,
            bot_token,
            &chat_id,
            fname,
            lname,
            uname,
            text,
        )
        .await;
    } else if reg_state == "AWAITING_OTP" {
        let is_six_digits = text.len() == 6 && text.chars().all(|c| c.is_ascii_digit());
        if !is_six_digits {
            let reply = json!({
                "chat_id": chat_id,
                "text": "🔢 Silakan masukkan <b>6 digit kode OTP</b> yang dikirim ke email Anda, atau tekan tombol di bawah untuk kirim ulang:",
                "parse_mode": "HTML",
                "reply_markup": {
                    "inline_keyboard": [[
                        { "text": "🔄 Kirim Ulang OTP", "callback_data": "resend_otp" }
                    ]]
                }
            });
            send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
            return;
        }

        let saved_otp = state_row
            .as_ref()
            .and_then(|r| r.try_get::<Option<String>, _>("email_otp").ok().flatten())
            .unwrap_or_default();
        let saved_email = state_row
            .as_ref()
            .and_then(|r| r.try_get::<Option<String>, _>("email").ok().flatten())
            .unwrap_or_default();
        let expires_at = state_row
            .as_ref()
            .and_then(|r| r.try_get::<Option<NaiveDateTime>, _>("email_otp_expires_at").ok().flatten());

        let now = Utc::now().naive_utc();
        let expired = expires_at.map(|exp| exp <= now).unwrap_or(true);
        if expired {
            let reply = json!({
                "chat_id": chat_id,
                "text": "⌛ <b>Kode OTP Kadaluarsa!</b>\nKode OTP berlaku maksimal 1 jam. Silakan klik tombol di bawah untuk meminta kode baru:",
                "parse_mode": "HTML",
                "reply_markup": {
                    "inline_keyboard": [[
                        { "text": "🔄 Kirim Ulang OTP", "callback_data": "resend_otp" }
                    ]]
                }
            });
            send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
        } else if saved_otp != text {
            let reply = json!({
                "chat_id": chat_id,
                "text": "❌ <b>Kode OTP Salah!</b>\nSilakan periksa kembali kode 6 digit di email Anda, atau klik tombol di bawah untuk kirim ulang:",
                "parse_mode": "HTML",
                "reply_markup": {
                    "inline_keyboard": [[
                        { "text": "🔄 Kirim Ulang OTP", "callback_data": "resend_otp" }
                    ]]
                }
            });
            send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
        } else {
            let _ = sqlx::query(
                "UPDATE telegram_contacts SET email_verified = TRUE, email_otp = NULL, email_otp_expires_at = NULL, reg_state = 'VERIFIED', is_active = TRUE, updated_at = CURRENT_TIMESTAMP WHERE bot_id = $1 AND chat_id = $2",
            )
            .bind(bot_id)
            .bind(&chat_id)
            .execute(&state.pg)
            .await;

            let reply = json!({
                "chat_id": chat_id,
                "text": format!(
                    "✅ <b>Verifikasi Email Berhasil!</b>\nEmail <code>{}</code> telah terhubung ke <b>{}</b>.\n\nApakah Anda juga ingin membagikan nomor HP Anda (opsional)?",
                    esc(&saved_email),
                    esc(bot_name)
                ),
                "parse_mode": "HTML",
                "reply_markup": {
                    "inline_keyboard": [[
                        { "text": "✅ Yes, Bagikan Nomor HP", "callback_data": "share_contact_yes" },
                        { "text": "❌ No", "callback_data": "share_contact_no" }
                    ]]
                }
            });
            send_tg_json(&state.http, bot_token, "sendMessage", &reply).await;
        }
    }
}

async fn run_bot_long_polling(
    state: AppState,
    bot_id: String,
    seen: Arc<Mutex<HashSet<String>>>,
    active_pollers: Arc<Mutex<HashSet<String>>>,
) {
    let mut offset: i64 = 0;
    loop {
        let row = sqlx::query(
            "SELECT name, bot_token, is_polling_active FROM telegram_bot_configs WHERE id = $1 LIMIT 1",
        )
        .bind(&bot_id)
        .fetch_optional(&state.pg)
        .await
        .ok()
        .flatten();
        let Some(b) = row else {
            active_pollers.lock().await.remove(&bot_id);
            return;
        };
        if !b.try_get::<bool, _>("is_polling_active").unwrap_or(true) {
            active_pollers.lock().await.remove(&bot_id);
            return;
        }
        let bot_name: String = b
            .try_get::<Option<String>, _>("name")
            .ok()
            .flatten()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "Darkosync".into());
        let bot_token: String = b.try_get("bot_token").unwrap_or_default();

        let url = format!(
            "https://api.telegram.org/bot{bot_token}/getUpdates?offset={offset}&limit=30&timeout=25"
        );
        let Ok(resp) = state
            .http
            .get(&url)
            .timeout(std::time::Duration::from_secs(30))
            .send()
            .await
        else {
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            continue;
        };
        let Ok(val) = resp.json::<Value>().await else {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            continue;
        };
        if let Some(updates) = val["result"].as_array() {
            for upd in updates {
                if let Some(uid) = upd["update_id"].as_i64() {
                    offset = uid + 1;
                }
                process_telegram_update(&state, &bot_id, &bot_name, &bot_token, upd, &seen).await;
            }
        }
    }
}

pub(super) async fn telegram_polling_loop(state: AppState) {
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    let seen = webhook_seen_cache();
    let active_pollers = Arc::new(Mutex::new(HashSet::<String>::new()));
    let mut commands_synced: HashSet<String> = HashSet::new();
    let mut webhooks_synced: HashSet<String> = HashSet::new();

    loop {
        let webhook_base = std::env::var("TELEGRAM_WEBHOOK_BASE_URL")
            .ok()
            .map(|s| s.trim().trim_end_matches('/').to_string())
            .filter(|s| !s.is_empty());

        let bots = sqlx::query("SELECT id, name, bot_token FROM telegram_bot_configs WHERE is_polling_active = TRUE")
            .fetch_all(&state.pg)
            .await
            .unwrap_or_default();

        for b in &bots {
            let bot_id: String = b.try_get("id").unwrap_or_default();
            let bot_token: String = b.try_get("bot_token").unwrap_or_default();
            if bot_id.is_empty() || bot_token.trim().is_empty() {
                continue;
            }
            if commands_synced.insert(format!("{bot_id}:{bot_token}")) {
                crate::features::telegram::commands::sync_bot_commands_for_bot(&state.pg, &state.http, &bot_id).await;
            }

            if let Some(ref base) = webhook_base {
                let wh_key = format!("{bot_id}:{bot_token}:{base}");
                if webhooks_synced.insert(wh_key) {
                    let wh_url = format!("{base}/api/telegram/webhook/{bot_id}");
                    let payload = json!({
                        "url": wh_url,
                        "drop_pending_updates": false
                    });
                    send_tg_json(&state.http, &bot_token, "setWebhook", &payload).await;
                    tracing::info!("Registered Telegram webhook for bot {bot_id} -> {wh_url}");
                }
            } else {
                let mut guard = active_pollers.lock().await;
                if guard.insert(bot_id.clone()) {
                    tokio::spawn(run_bot_long_polling(
                        state.clone(),
                        bot_id,
                        seen.clone(),
                        active_pollers.clone(),
                    ));
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(15)).await;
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
                        let reply_markup = prepare_interactive_reply_markup(
                            &state.pg,
                            &w_cur.bot_id,
                            &target_cid,
                            &msg,
                            row_map,
                            w_cur.connection_id.as_deref(),
                        )
                        .await;
                        let mut task = json!({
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
                        if let Some(rm) = &reply_markup {
                            task["replyMarkup"] = rm.clone();
                        }
                        if state.config.scheduling_enabled && enqueue_telegram_task(&state.redis, &task).await {
                            sent_total += 1;
                        } else {
                            match send_telegram_message_with_markup(&state.http, &state.tg_rate_limiter, &bot_token, &target_cid, &msg, reply_markup.as_ref(), 3).await {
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
