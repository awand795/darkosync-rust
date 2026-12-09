use axum::{extract::{Query, State}, http::StatusCode, response::{Html, IntoResponse}, Json};
use chrono::{Duration as ChronoDuration, Utc};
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
            "SELECT connection_id, verification_user_table, verification_token_column, verification_status_column, verification_success_url FROM api_endpoints WHERE id = $1",
        )
        .bind(eid)
        .fetch_all(&state.pg)
        .await
        .unwrap_or_default()
    } else {
        sqlx::query(
            "SELECT connection_id, verification_user_table, verification_token_column, verification_status_column, verification_success_url FROM api_endpoints WHERE enable_email_verification = TRUE OR auth_action = 'REGISTER'",
        )
        .fetch_all(&state.pg)
        .await
        .unwrap_or_default()
    };

    for r in rows {
        let conn_id: String = r.try_get("connection_id").unwrap_or_default();
        let table: String = r.try_get::<Option<String>, _>("verification_user_table").ok().flatten().unwrap_or_default();
        let tok_col: String = r.try_get::<Option<String>, _>("verification_token_column").ok().flatten().unwrap_or_else(|| "verification_token".to_string());
        let st_col: String = r.try_get::<Option<String>, _>("verification_status_column").ok().flatten().unwrap_or_else(|| "email_verifikasi".to_string());
        if table.trim().is_empty() {
            continue;
        }
        if let Ok(spec) = db_drivers::load_conn_spec_by_id(&state.pg, &conn_id).await {
            let safe_tok = token.replace('\'', "''");
            let sql = format!("UPDATE {table} SET {st_col} = TRUE, {tok_col} = NULL WHERE {tok_col} = '{safe_tok}'");
            if let Ok(cnt) = db_drivers::execute_statement(&spec, &state.ssh, &sql).await {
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
    let eid = body.get("endpoint_id").and_then(|v| v.as_str()).unwrap_or("").trim();
    let row_opt = sqlx::query(
        "SELECT id, connection_id, verification_user_table, verification_token_column, verification_status_column, email_param, verification_mail_from, verification_email_subject, verification_email_template, verification_endpoint_path FROM api_endpoints WHERE ($1 <> '' AND id = $1) OR enable_email_verification = TRUE LIMIT 1",
    )
    .bind(eid)
    .fetch_optional(&state.pg)
    .await
    .ok()
    .flatten();

    if let Some(r) = row_opt {
        let ep_id: String = r.try_get("id").unwrap_or_default();
        let conn_id: String = r.try_get("connection_id").unwrap_or_default();
        let table: String = r.try_get::<Option<String>, _>("verification_user_table").ok().flatten().unwrap_or_default();
        let tok_col: String = r.try_get::<Option<String>, _>("verification_token_column").ok().flatten().unwrap_or_else(|| "verification_token".to_string());
        let email_col: String = r.try_get::<Option<String>, _>("email_param").ok().flatten().unwrap_or_else(|| "email".to_string());
        let mail_from: Option<String> = r.try_get("verification_mail_from").ok().flatten();
        let mail_subj: Option<String> = r.try_get("verification_email_subject").ok().flatten();
        let mail_tpl: Option<String> = r.try_get("verification_email_template").ok().flatten();
        let vpath: String = r.try_get::<Option<String>, _>("verification_endpoint_path").ok().flatten().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| "/api/auth/verify-email".into());
        if !table.trim().is_empty() {
            if let Ok(spec) = db_drivers::load_conn_spec_by_id(&state.pg, &conn_id).await {
                let new_tok = format!("{}{}", Uuid::new_v4().to_string().replace('-', ""), Uuid::new_v4().to_string().replace('-', ""));
                let sql = format!("UPDATE {table} SET {tok_col} = '{new_tok}' WHERE LOWER({email_col}) = LOWER('{}')", email.replace('\'', "''"));
                let _ = db_drivers::execute_statement(&spec, &state.ssh, &sql).await;
                let base_url = state.config.public_backend_url.trim_end_matches('/');
                let verify_link = format!("{base_url}{vpath}?token={new_tok}&endpoint_id={ep_id}");
                let (subj, html) = crate::infra::mailer::render_verification_email(
                    mail_subj.as_deref(),
                    mail_tpl.as_deref(),
                    "Darkosync",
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
            }
        }
    }

    (
        StatusCode::OK,
        Json(json!({
            "success": true,
            "message": format!("Permintaan verifikasi email diproses untuk {email}.")
        })),
    )
}

pub(super) async fn resolve_otp_target_spec(
    state: &AppState,
    endpoint_id: Option<&str>,
) -> Result<(db_drivers::TargetConnSpec, String, String), String> {
    let row = if let Some(eid) = endpoint_id.map(str::trim).filter(|s| !s.is_empty()) {
        sqlx::query("SELECT connection_id, verification_user_table, password_hash_column FROM api_endpoints WHERE id = $1")
            .bind(eid)
            .fetch_optional(&state.pg)
            .await
            .ok()
            .flatten()
    } else {
        sqlx::query("SELECT connection_id, verification_user_table, password_hash_column FROM api_endpoints WHERE endpoint_path LIKE '%kim3%login%' OR endpoint_path LIKE '%auth%login%' LIMIT 1")
            .fetch_optional(&state.pg)
            .await
            .ok()
            .flatten()
    };

    if let Some(r) = row {
        let cid: String = r.try_get("connection_id").unwrap_or_default();
        let tbl: String = r
            .try_get::<Option<String>, _>("verification_user_table")
            .ok()
            .flatten()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "sch_fleet.ms_user".to_string());
        let pcol: String = r
            .try_get::<Option<String>, _>("password_hash_column")
            .ok()
            .flatten()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "password_hash".to_string());
        let spec = db_drivers::load_conn_spec_by_id(&state.pg, &cid).await?;
        Ok((spec, tbl, pcol))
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
    if let Ok((_, urows)) = db_drivers::execute_query_rows(
        &spec,
        &state.ssh,
        &format!("SELECT email FROM {tbl} WHERE LOWER(email) = LOWER('{safe_email}') LIMIT 1"),
    )
    .await
    {
        if urows.is_empty() {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "success": false, "message": "Email tidak ditemukan." })),
            );
        }
    }

    let code: u32 = rand::thread_rng().gen_range(100000..=999999);
    let otp = code.to_string();
    let exp = (Utc::now() + ChronoDuration::minutes(15)).format("%Y-%m-%d %H:%M:%S").to_string();
    let _ = db_drivers::execute_statement(
        &spec,
        &state.ssh,
        &format!("UPDATE sch_fleet.password_reset_otp SET is_used = TRUE WHERE LOWER(email) = LOWER('{safe_email}') AND is_used = FALSE"),
    )
    .await;
    if let Err(e) = db_drivers::execute_statement(
        &spec,
        &state.ssh,
        &format!("INSERT INTO sch_fleet.password_reset_otp (email, otp_code, expires_at, is_used, created_at) VALUES ('{safe_email}', '{otp}', '{exp}', FALSE, NOW())"),
    )
    .await
    {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "success": false, "message": e })),
        );
    }

    let (subj, html) = crate::infra::mailer::render_otp_email(None, None, "Darkosync", "", email, &otp, "15 menit");
    let cfg_c = state.config.clone();
    let to_c = email.to_string();
    tokio::spawn(async move {
        if let Err(e) = crate::infra::mailer::send_html_email(&cfg_c, &to_c, &subj, &html, None).await {
            tracing::warn!("SMTP OTP email failed for {to_c}: {e}");
        }
    });
    (
        StatusCode::OK,
        Json(json!({
            "success": true,
            "message": format!("Kode OTP telah dikirim ke {email}"),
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
        "SELECT id FROM sch_fleet.password_reset_otp WHERE LOWER(email) = LOWER('{}') AND otp_code = '{}' AND is_used = FALSE AND expires_at > NOW() LIMIT 1",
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
        "SELECT id FROM sch_fleet.password_reset_otp WHERE LOWER(email) = LOWER('{safe_email}') AND otp_code = '{safe_otp}' AND is_used = FALSE AND expires_at > NOW() LIMIT 1"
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

    let upd_sql = format!(
        "UPDATE {tbl} SET {pcol} = '{}' WHERE LOWER(email) = LOWER('{safe_email}')",
        hashed.replace('\'', "''")
    );
    match db_drivers::execute_statement(&spec, &state.ssh, &upd_sql).await {
        Ok(0) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "success": false, "message": "User dengan email tersebut tidak ditemukan." })),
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
