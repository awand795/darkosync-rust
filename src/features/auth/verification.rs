use axum::{extract::{Query, State}, http::StatusCode, response::{Html, IntoResponse}, Json};
use rand::Rng;
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::Row;
use uuid::Uuid;
use crate::features::AppState;
use crate::infra::{db_drivers, jwt_auth};

#[derive(Deserialize)]
pub struct VerifyEmailQuery {
    pub token: Option<String>,
    pub endpoint_id: Option<String>,
}

fn extract_target_table(explicit_tbl: Option<&str>, sql_query: Option<&str>) -> String {
    if let Some(t) = explicit_tbl.map(str::trim).filter(|s| !s.is_empty()) {
        return t.to_string();
    }
    if let Some(sql) = sql_query {
        if let Ok(re) = regex::Regex::new(r#"(?i)INSERT\s+INTO\s+([a-zA-Z0-9_.`"-]+)"#) {
            if let Some(cap) = re.captures(sql) {
                let t = cap[1].trim_matches(|c| c == '"' || c == '`');
                if !t.is_empty() {
                    return t.to_string();
                }
            }
        }
    }
    "public.pengguna".to_string()
}

pub async fn verify_email_get(
    State(state): State<AppState>,
    Query(q): Query<VerifyEmailQuery>,
) -> (StatusCode, Html<String>) {
    let token = q.token.unwrap_or_default().trim().to_string();
    if token.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Html("<h2>Verifikasi Gagal</h2><p>Token verifikasi tidak ditemukan.</p>".to_string()),
        );
    }

    let rows = if let Some(eid) = q.endpoint_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        sqlx::query(
            "SELECT connection_id, sql_query, verification_user_table, verification_token_column, verification_status_column, verification_success_url FROM api_endpoints WHERE id = $1",
        )
        .bind(eid)
        .fetch_all(&state.pg)
        .await
        .unwrap_or_default()
    } else {
        sqlx::query(
            "SELECT connection_id, sql_query, verification_user_table, verification_token_column, verification_status_column, verification_success_url FROM api_endpoints WHERE enable_email_verification = TRUE OR auth_action = 'REGISTER'",
        )
        .fetch_all(&state.pg)
        .await
        .unwrap_or_default()
    };

    for r in rows {
        let conn_id: String = r.try_get("connection_id").unwrap_or_default();
        let sql_q: Option<String> = r.try_get("sql_query").ok().flatten();
        let table = extract_target_table(
            r.try_get::<Option<String>, _>("verification_user_table").ok().flatten().as_deref(),
            sql_q.as_deref(),
        );
        let tok_col: String = r.try_get::<Option<String>, _>("verification_token_column").ok().flatten().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| "verification_token".to_string());
        let st_col: String = r.try_get::<Option<String>, _>("verification_status_column").ok().flatten().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| "is_verified".to_string());
        if let Ok(spec) = db_drivers::load_conn_spec_by_id(&state.pg, &conn_id).await {
            let safe_tok = token.replace('\'', "''");
            let sql_with_dt = format!("UPDATE {table} SET {st_col} = TRUE, {tok_col} = NULL, email_verified_at = NOW() WHERE {tok_col} = '{safe_tok}'");
            let upd_res = match db_drivers::execute_statement(&spec, &state.ssh, &sql_with_dt).await {
                Ok(cnt) => Ok(cnt),
                Err(_) => {
                    let sql_plain = format!("UPDATE {table} SET {st_col} = TRUE, {tok_col} = NULL WHERE {tok_col} = '{safe_tok}'");
                    db_drivers::execute_statement(&spec, &state.ssh, &sql_plain).await
                }
            };
            if let Ok(cnt) = upd_res {
                if cnt > 0 {
                    let success_url: Option<String> = r.try_get("verification_success_url").ok().flatten();
                    return (
                        StatusCode::OK,
                        Html(crate::infra::mailer::render_verify_landing_page(
                            true,
                            "Verifikasi Email Berhasil!",
                            "Akun Anda telah aktif dan siap digunakan untuk login.",
                            success_url.as_deref(),
                        )),
                    );
                }
            }
        }
    }

    (
        StatusCode::OK,
        Html(crate::infra::mailer::render_verify_landing_page(
            false,
            "Token Tidak Valid / Sudah Digunakan",
            "Silakan minta ulang email verifikasi melalui aplikasi.",
            None,
        )),
    )
}

pub async fn resend_verification_post(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let email = body.get("email").and_then(|v| v.as_str()).unwrap_or("").trim();
    if email.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "message": "Email wajib diisi." })),
        );
    }
    let eid = body.get("endpoint_id").or_else(|| body.get("endpointId")).and_then(|v| v.as_str()).unwrap_or("").trim();
    let rows = sqlx::query(
        "SELECT id, name, connection_id, sql_query, verification_user_table, verification_token_column, verification_status_column, email_param, verification_mail_from, verification_email_subject, verification_email_template, verification_endpoint_path FROM api_endpoints WHERE ($1 <> '' AND id = $1) OR enable_email_verification = TRUE ORDER BY CASE WHEN id = $1 THEN 0 ELSE 1 END",
    )
    .bind(eid)
    .fetch_all(&state.pg)
    .await
    .unwrap_or_default();

    let safe_email = email.replace('\'', "''");
    for r in rows {
        let ep_id: String = r.try_get("id").unwrap_or_default();
        let ep_name: String = r.try_get::<Option<String>, _>("name").ok().flatten().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| "Darkosync".into());
        let conn_id: String = r.try_get("connection_id").unwrap_or_default();
        let sql_q: Option<String> = r.try_get("sql_query").ok().flatten();
        let table = extract_target_table(
            r.try_get::<Option<String>, _>("verification_user_table").ok().flatten().as_deref(),
            sql_q.as_deref(),
        );
        let tok_col: String = r.try_get::<Option<String>, _>("verification_token_column").ok().flatten().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| "verification_token".to_string());
        let st_col: String = r.try_get::<Option<String>, _>("verification_status_column").ok().flatten().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| "is_verified".to_string());
        let email_col: String = r.try_get::<Option<String>, _>("email_param").ok().flatten().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| "email".to_string());
        let mail_from: Option<String> = r.try_get("verification_mail_from").ok().flatten();
        let mail_subj: Option<String> = r.try_get("verification_email_subject").ok().flatten();
        let mail_tpl: Option<String> = r.try_get("verification_email_template").ok().flatten();
        let vpath: String = r.try_get::<Option<String>, _>("verification_endpoint_path").ok().flatten().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| "/api/auth/verify-email".into());

        if let Ok(spec) = db_drivers::load_conn_spec_by_id(&state.pg, &conn_id).await {
            let chk_sql = format!("SELECT {st_col} FROM {table} WHERE LOWER({email_col}) = LOWER('{safe_email}') LIMIT 1");
            if let Ok((_, urows)) = db_drivers::execute_query_rows(&spec, &state.ssh, &chk_sql).await {
                if urows.is_empty() {
                    continue;
                }
                let already = urows[0]
                    .values()
                    .next()
                    .map(|v| match v {
                        Value::Bool(b) => *b,
                        Value::Number(n) => n.as_i64().unwrap_or(0) != 0,
                        Value::String(s) => s.eq_ignore_ascii_case("true") || s == "1" || s.eq_ignore_ascii_case("y"),
                        _ => false,
                    })
                    .unwrap_or(false);
                if already {
                    return (
                        StatusCode::OK,
                        Json(json!({
                            "success": true,
                            "already_verified": true,
                            "message": "Email Anda sudah terverifikasi sebelumnya."
                        })),
                    );
                }
                let new_tok = format!("{}{}", Uuid::new_v4().to_string().replace('-', ""), Uuid::new_v4().to_string().replace('-', ""));
                let sql = format!("UPDATE {table} SET {tok_col} = '{new_tok}' WHERE LOWER({email_col}) = LOWER('{safe_email}')");
                let _ = db_drivers::execute_statement(&spec, &state.ssh, &sql).await;
                let base_url = state.config.public_backend_url.trim_end_matches('/');
                let verify_link = format!("{base_url}{vpath}?token={new_tok}&endpoint_id={ep_id}");
                let (subj, html) = crate::infra::mailer::render_verification_email(
                    mail_subj.as_deref(),
                    mail_tpl.as_deref(),
                    &ep_name,
                    "",
                    email,
                    &verify_link,
                    &new_tok,
                );
                let cfg_c = state.config.clone();
                let to_c = email.to_string();
                tokio::spawn(async move {
                    if let Err(e) = crate::infra::mailer::send_html_email(&cfg_c, &to_c, &subj, &html, mail_from.as_deref()).await {
                        tracing::warn!("SMTP verification email failed for {to_c}: {e}");
                    }
                });
                return (
                    StatusCode::OK,
                    Json(json!({
                        "success": true,
                        "message": format!("Email verifikasi berhasil dikirim ulang ke {email}.")
                    })),
                );
            }
        }
    }

    (
        StatusCode::NOT_FOUND,
        Json(json!({
            "success": false,
            "message": format!("Email {email} tidak ditemukan.")
        })),
    )
}

pub(super) async fn resolve_otp_target_spec(
    state: &AppState,
    endpoint_id: Option<&str>,
) -> Result<(db_drivers::TargetConnSpec, String, String), String> {
    let row = if let Some(eid) = endpoint_id.map(str::trim).filter(|s| !s.is_empty()) {
        sqlx::query("SELECT connection_id, sql_query, verification_user_table, password_hash_column FROM api_endpoints WHERE id = $1")
            .bind(eid)
            .fetch_optional(&state.pg)
            .await
            .ok()
            .flatten()
    } else {
        sqlx::query(
            r#"
            SELECT connection_id, sql_query, verification_user_table, password_hash_column
            FROM api_endpoints
            WHERE LOWER(endpoint_path) LIKE '%kim3/auth/forgot-password%'
               OR LOWER(endpoint_path) LIKE '%kim3/auth/register%'
               OR LOWER(endpoint_path) LIKE '%kim3%login%'
               OR LOWER(endpoint_path) LIKE '%auth%login%'
            ORDER BY CASE
                WHEN LOWER(endpoint_path) LIKE '%forgot-password%' THEN 0
                WHEN LOWER(endpoint_path) LIKE '%register%' THEN 1
                ELSE 2
            END
            LIMIT 1
            "#,
        )
        .fetch_optional(&state.pg)
        .await
        .ok()
        .flatten()
    };

    if let Some(r) = row {
        let cid: String = r.try_get("connection_id").unwrap_or_default();
        let sql_q: Option<String> = r.try_get("sql_query").ok().flatten();
        let tbl = extract_target_table(
            r.try_get::<Option<String>, _>("verification_user_table").ok().flatten().as_deref(),
            sql_q.as_deref(),
        );
        let pcol: String = r
            .try_get::<Option<String>, _>("password_hash_column")
            .ok()
            .flatten()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "password_hash".to_string());
        let spec = db_drivers::load_conn_spec_by_id(&state.pg, &cid).await?;
        Ok((spec, tbl, pcol))
    } else if let Ok(Some(fb_id)) = sqlx::query_scalar::<_, String>(
        "SELECT id FROM connections WHERE id = '1790047562834' OR LOWER(name) LIKE '%web fleet%' LIMIT 1",
    )
    .fetch_optional(&state.pg)
    .await
    {
        let spec = db_drivers::load_conn_spec_by_id(&state.pg, &fb_id).await?;
        Ok((spec, "public.pengguna".to_string(), "password_hash".to_string()))
    } else {
        Err("Endpoint auth target belum dikonfigurasi.".to_string())
    }
}

pub async fn forgot_password(
    State(state): State<AppState>,
    Query(q): Query<VerifyEmailQuery>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let email = body.get("email").and_then(|v| v.as_str()).unwrap_or("").trim();
    if email.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "message": "Email wajib diisi." })),
        );
    }

    let (spec, tbl, _pcol) = match resolve_otp_target_spec(&state, q.endpoint_id.as_deref()).await {
        Ok(v) => v,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "success": false, "message": e }))),
    };

    let safe_email = email.replace('\'', "''");
    let mut recipient_name = String::new();
    if let Ok((_, urows)) = db_drivers::execute_query_rows(
        &spec,
        &state.ssh,
        &format!("SELECT * FROM {tbl} WHERE LOWER(email) = LOWER('{safe_email}') LIMIT 1"),
    )
    .await
    {
        if urows.is_empty() {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "success": false, "message": "Email tidak ditemukan." })),
            );
        }
        let u = &urows[0];
        let inactive = u.get("status_aktif").and_then(|v| v.as_bool()) == Some(false)
            || u.get("status_no_aktif").and_then(|v| v.as_bool()) == Some(true);
        if inactive {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "success": false, "message": "Akun Anda tidak aktif. Hubungi administrator." })),
            );
        }
        recipient_name = u
            .get("nama_lengkap")
            .or_else(|| u.get("name"))
            .or_else(|| u.get("nama"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
    }

    let code: u32 = rand::thread_rng().gen_range(100000..=999999);
    let otp = code.to_string();
    let _ = db_drivers::execute_statement(
        &spec,
        &state.ssh,
        &format!("UPDATE sch_fleet.password_reset_otp SET is_used = TRUE WHERE LOWER(email) = LOWER('{safe_email}') AND is_used = FALSE"),
    )
    .await;
    if let Err(e) = db_drivers::execute_statement(
        &spec,
        &state.ssh,
        &format!("INSERT INTO sch_fleet.password_reset_otp (email, otp_code, expires_at, is_used, created_at) VALUES ('{safe_email}', '{otp}', NOW() + INTERVAL '15 minutes', FALSE, NOW())"),
    )
    .await
    {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "success": false, "message": e })),
        );
    }

    let ep_mail = sqlx::query(
        "SELECT name, verification_mail_from, verification_email_subject, verification_email_template, success_message FROM api_endpoints WHERE ($1 <> '' AND id = $1) OR endpoint_path LIKE '%forgot-password%' LIMIT 1",
    )
    .bind(q.endpoint_id.as_deref().unwrap_or(""))
    .fetch_optional(&state.pg)
    .await
    .ok()
    .flatten();
    let app_name = ep_mail.as_ref().and_then(|r| r.try_get::<Option<String>, _>("name").ok().flatten()).filter(|s| !s.trim().is_empty()).unwrap_or_else(|| "Darkosync".into());
    let mail_from = ep_mail.as_ref().and_then(|r| r.try_get::<Option<String>, _>("verification_mail_from").ok().flatten());
    let mail_subj = ep_mail.as_ref().and_then(|r| r.try_get::<Option<String>, _>("verification_email_subject").ok().flatten());
    let mail_tpl = ep_mail.as_ref().and_then(|r| r.try_get::<Option<String>, _>("verification_email_template").ok().flatten());
    let custom_msg = ep_mail.as_ref().and_then(|r| r.try_get::<Option<String>, _>("success_message").ok().flatten()).filter(|s| !s.trim().is_empty());

    let (subj, html) = crate::infra::mailer::render_otp_email(
        mail_subj.as_deref(),
        mail_tpl.as_deref(),
        &app_name,
        &recipient_name,
        email,
        &otp,
        "15 menit",
    );
    let cfg_c = state.config.clone();
    let to_c = email.to_string();
    tokio::spawn(async move {
        if let Err(e) = crate::infra::mailer::send_html_email(&cfg_c, &to_c, &subj, &html, mail_from.as_deref()).await {
            tracing::warn!("SMTP OTP email failed for {to_c}: {e}");
        }
    });
    (
        StatusCode::OK,
        Json(json!({
            "success": true,
            "message": custom_msg.unwrap_or_else(|| format!("Kode OTP telah dikirim ke {email}")),
            "email": email
        })),
    )
}

pub async fn verify_otp(
    State(state): State<AppState>,
    Query(q): Query<VerifyEmailQuery>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let email = body.get("email").and_then(|v| v.as_str()).unwrap_or("").trim();
    let otp = body.get("otp").and_then(|v| v.as_str()).unwrap_or("").trim();
    if email.is_empty() || otp.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "message": "Email dan OTP wajib diisi." })),
        );
    }
    let (spec, _tbl, _pcol) = match resolve_otp_target_spec(&state, q.endpoint_id.as_deref()).await {
        Ok(v) => v,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "success": false, "message": e }))),
    };

    let sql = format!(
        "SELECT id FROM sch_fleet.password_reset_otp WHERE LOWER(TRIM(email)) = LOWER(TRIM('{}')) AND otp_code = '{}' AND is_used = FALSE AND expires_at > NOW() ORDER BY id DESC LIMIT 1",
        email.replace('\'', "''"),
        otp.replace('\'', "''")
    );
    match db_drivers::execute_query_rows(&spec, &state.ssh, &sql).await {
        Ok((_, rows)) if !rows.is_empty() => (
            StatusCode::OK,
            Json(json!({ "success": true, "message": "Kode OTP valid." })),
        ),
        Ok(_) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "message": "Kode OTP salah atau sudah kadaluarsa." })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "success": false, "message": e })),
        ),
    }
}

pub async fn reset_password(
    State(state): State<AppState>,
    Query(q): Query<VerifyEmailQuery>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let email = body.get("email").and_then(|v| v.as_str()).unwrap_or("").trim();
    let otp = body.get("otp").and_then(|v| v.as_str()).unwrap_or("").trim();
    let new_pw = body
        .get("password_baru")
        .or_else(|| body.get("password"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if email.is_empty() || otp.is_empty() || new_pw.len() < 6 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "message": "Email, OTP, dan password minimal 6 karakter wajib diisi." })),
        );
    }

    let (spec, tbl, pcol) = match resolve_otp_target_spec(&state, q.endpoint_id.as_deref()).await {
        Ok(v) => v,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "success": false, "message": e }))),
    };

    let safe_email = email.replace('\'', "''");
    let safe_otp = otp.replace('\'', "''");
    let check_sql = format!(
        "SELECT id FROM sch_fleet.password_reset_otp WHERE LOWER(TRIM(email)) = LOWER(TRIM('{safe_email}')) AND otp_code = '{safe_otp}' AND is_used = FALSE AND expires_at > NOW() ORDER BY id DESC LIMIT 1"
    );
    let otp_id = match db_drivers::execute_query_rows(&spec, &state.ssh, &check_sql).await {
        Ok((_, rows)) if !rows.is_empty() => rows[0]
            .get("id")
            .map(db_drivers::json_scalar_to_string)
            .unwrap_or_default(),
        Ok(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "success": false, "message": "Kode OTP tidak valid atau sudah kadaluarsa." })),
            )
        }
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "success": false, "message": e }))),
    };

    let hashed = match jwt_auth::hash_password(new_pw) {
        Ok(h) => h,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "success": false, "message": e }))),
    };

    let safe_hash = hashed.replace('\'', "''");
    let upd_audit_sql = format!(
        "UPDATE {tbl} SET {pcol} = '{safe_hash}', update_by = 'RESET_PASSWORD_OTP', update_dt = NOW() WHERE LOWER(TRIM(email)) = LOWER(TRIM('{safe_email}'))"
    );
    let upd_res = match db_drivers::execute_statement(&spec, &state.ssh, &upd_audit_sql).await {
        Ok(n) => Ok(n),
        Err(_) => {
            let upd_fallback_sql = format!(
                "UPDATE {tbl} SET {pcol} = '{safe_hash}' WHERE LOWER(TRIM(email)) = LOWER(TRIM('{safe_email}'))"
            );
            db_drivers::execute_statement(&spec, &state.ssh, &upd_fallback_sql).await
        }
    };
    match upd_res {
        Ok(0) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "success": false, "message": "Pengguna dengan email tersebut tidak ditemukan." })),
            );
        }
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "success": false, "message": e }))),
        Ok(_) => {}
    }
    if !otp_id.is_empty() {
        let mark_sql = if otp_id.chars().all(|c| c.is_ascii_digit()) {
            format!("UPDATE sch_fleet.password_reset_otp SET is_used = TRUE WHERE id = {otp_id}")
        } else {
            format!("UPDATE sch_fleet.password_reset_otp SET is_used = TRUE WHERE id = '{}'", otp_id.replace('\'', "''"))
        };
        let _ = db_drivers::execute_statement(&spec, &state.ssh, &mark_sql).await;
    }

    (
        StatusCode::OK,
        Json(json!({ "success": true, "message": "Password berhasil direset." })),
    )
}

pub async fn execute_verify_email_for_token(state: &AppState, token: &str, endpoint_id: Option<&str>) -> (StatusCode, Html<String>) {
    verify_email_get(
        State(state.clone()),
        Query(VerifyEmailQuery {
            token: Some(token.to_string()),
            endpoint_id: endpoint_id.map(str::to_string),
        }),
    ).await
}
