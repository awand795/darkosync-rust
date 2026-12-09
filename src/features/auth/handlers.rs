use axum::{extract::{Path, State}, http::{header, HeaderMap, StatusCode}, response::IntoResponse, Json};
use chrono::{NaiveDateTime, Utc};
use serde_json::{json, Map, Value};
use sqlx::Row;
use uuid::Uuid;
use crate::features::AppState;
use crate::infra::jwt_auth;

fn extract_bearer_claims(headers: &HeaderMap, jwt_secret: &str) -> Result<Map<String, Value>, (StatusCode, Json<Value>)> {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim();
    if auth.len() <= 7 || !auth[..7].eq_ignore_ascii_case("bearer ") {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "success": false, "error": "Header Authorization Bearer wajib diisi" })),
        ));
    }
    let tok = auth[7..].trim();
    jwt_auth::validate_access_token(tok, jwt_secret)
        .map_err(|e| (StatusCode::UNAUTHORIZED, Json(json!({ "success": false, "error": e }))))
}

pub(super) async fn register_customer_default(state: State<AppState>, body: Json<Value>) -> impl IntoResponse {
    register_customer_impl(&state, "bengkel-kim3", body.0).await
}
pub(super) async fn register_customer_app(
    state: State<AppState>,
    Path(app_id): Path<String>,
    body: Json<Value>,
) -> impl IntoResponse {
    register_customer_impl(&state, &app_id, body.0).await
}

pub(super) async fn register_customer_impl(state: &AppState, app_id: &str, body: Value) -> (StatusCode, Json<Value>) {
    let app = match super::apps::load_auth_app(&state.pg, app_id).await {
        Ok(a) if a.is_active => a,
        Ok(_) => return (StatusCode::NOT_FOUND, Json(json!({ "success": false, "error": "Aplikasi tidak aktif." }))),
        Err(e) => return e,
    };
    if !app.is_active {
        return (StatusCode::FORBIDDEN, Json(json!({ "success": false, "error": "Auth App tidak aktif" })));
    }
    let roles: Vec<String> = app
        .allowed_roles
        .split(',')
        .map(|s| s.trim().to_ascii_uppercase())
        .collect();
    if !roles.iter().any(|r| r == "CUSTOMER") {
        return (StatusCode::FORBIDDEN, Json(json!({ "success": false, "error": "Role CUSTOMER tidak diizinkan untuk app ini" })));
    }

    let name = body.get("name").and_then(|v| v.as_str()).unwrap_or("").trim();
    let email = body.get("email").and_then(|v| v.as_str()).unwrap_or("").trim().to_ascii_lowercase();
    let password = body.get("password").and_then(|v| v.as_str()).unwrap_or("");
    let phone = body.get("phone").and_then(|v| v.as_str()).map(|s| s.trim().to_string());

    if name.is_empty() || email.is_empty() || password.len() < 8 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "error": "name, email, dan password (min 8 karakter) wajib diisi." })),
        );
    }

    let exists: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sch_sync.users WHERE LOWER(app_id) = LOWER($1) AND LOWER(email) = LOWER($2)",
    )
    .bind(&app.id)
    .bind(&email)
    .fetch_one(&state.pg)
    .await
    .unwrap_or(0);
    if exists > 0 {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "success": false, "error": "Email sudah terdaftar pada aplikasi ini." })),
        );
    }

    let mut company_id = body
        .get("companyId")
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    if let Some(ref cid) = company_id {
        let exists: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM sch_sync.companies WHERE id = $1 AND app_id = $2")
            .bind(cid)
            .bind(&app.id)
            .fetch_one(&state.pg)
            .await
            .unwrap_or(0);
        if exists == 0 {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "success": false, "error": "Company ID tidak ditemukan pada aplikasi ini." })),
            );
        }
    } else {
        let raw_cname = body.get("companyName").and_then(|v| v.as_str()).unwrap_or("").trim();
        let cname = if raw_cname.is_empty() { name.trim() } else { raw_cname };
        if !cname.is_empty() {
            let existing_cid: Option<String> = sqlx::query_scalar(
                "SELECT id FROM sch_sync.companies WHERE app_id = $1 AND LOWER(name) = LOWER($2) LIMIT 1",
            )
            .bind(&app.id)
            .bind(cname)
            .fetch_optional(&state.pg)
            .await
            .ok()
            .flatten();
            if let Some(found_cid) = existing_cid {
                company_id = Some(found_cid);
            } else {
                let cid = Uuid::new_v4().to_string();
                let cphone = body.get("companyPhone").and_then(|v| v.as_str()).map(str::trim);
                let caddr = body.get("companyAddress").and_then(|v| v.as_str()).map(str::trim);
                let _ = sqlx::query(
                    "INSERT INTO sch_sync.companies (id, app_id, name, phone, email, address) VALUES ($1,$2,$3,$4,$5,$6)",
                )
                .bind(&cid)
                .bind(&app.id)
                .bind(cname)
                .bind(cphone)
                .bind(&email)
                .bind(caddr)
                .execute(&state.pg)
                .await;
                company_id = Some(cid);
            }
        }
    }

    let hash = match jwt_auth::hash_password(password) {
        Ok(h) => h,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "success": false, "error": e }))),
    };
    let uid = Uuid::new_v4().to_string();

    if let Err(e) = sqlx::query(
        r#"
        INSERT INTO sch_sync.users (id, app_id, user_type, role, company_id, name, email, password_hash, phone, is_active)
        VALUES ($1,$2,'CUSTOMER','CUSTOMER',$3,$4,$5,$6,$7,TRUE)
        "#,
    )
    .bind(&uid)
    .bind(&app.id)
    .bind(company_id.as_deref())
    .bind(name)
    .bind(&email)
    .bind(&hash)
    .bind(phone.as_deref())
    .execute(&state.pg)
    .await
    {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "success": false, "error": e.to_string() })));
    }

    match jwt_auth::issue_app_token_pair(
        &state.pg,
        &state.config.jwt_secret,
        &uid,
        &app.id,
        "CUSTOMER",
        "CUSTOMER",
        company_id.as_deref(),
        &email,
        name,
        app.access_token_ttl_minutes as i64,
        app.refresh_token_ttl_days as i64,
    )
    .await
    {
        Ok(pair) => {
            let mut u = pair.user.clone();
            if let Some(m) = u.as_object_mut() {
                m.insert("phone".into(), json!(phone));
            }
            (
                StatusCode::CREATED,
                Json(json!({
                    "success": true,
                    "message": "Registrasi customer berhasil",
                    "accessToken": pair.access_token,
                    "refreshToken": pair.refresh_token,
                    "expiresIn": pair.expires_in,
                    "user": u
                })),
            )
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "success": false, "error": e }))),
    }
}

pub(super) async fn register_staff_default(
    state: State<AppState>,
    headers: HeaderMap,
    body: Json<Value>,
) -> impl IntoResponse {
    register_staff_impl(&state, "bengkel-kim3", &headers, body.0).await
}
pub(super) async fn register_staff_app(
    state: State<AppState>,
    Path(app_id): Path<String>,
    headers: HeaderMap,
    body: Json<Value>,
) -> impl IntoResponse {
    register_staff_impl(&state, &app_id, &headers, body.0).await
}

pub(super) async fn register_staff_impl(
    state: &AppState,
    app_id: &str,
    headers: &HeaderMap,
    body: Value,
) -> (StatusCode, Json<Value>) {
    let claims = match extract_bearer_claims(headers, &state.config.jwt_secret) {
        Ok(c) => c,
        Err(e) => return e,
    };
    let caller_role = claims.get("role").and_then(|v| v.as_str()).unwrap_or("");
    let caller_app = claims.get("appId").and_then(|v| v.as_str()).unwrap_or("");
    if !caller_role.eq_ignore_ascii_case("ADMIN") || !caller_app.eq_ignore_ascii_case(app_id) {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "success": false, "error": "Hanya ADMIN aplikasi terkait yang dapat mendaftarkan staff." })),
        );
    }

    let app = match super::apps::load_auth_app(&state.pg, app_id).await {
        Ok(a) if a.is_active => a,
        Ok(_) => return (StatusCode::NOT_FOUND, Json(json!({ "success": false, "error": "Aplikasi tidak aktif." }))),
        Err(e) => return e,
    };
    let role = body.get("role").and_then(|v| v.as_str()).unwrap_or("").trim().to_ascii_uppercase();
    let allowed: Vec<String> = app
        .allowed_roles
        .split(',')
        .map(|s| s.trim().to_ascii_uppercase())
        .collect();
    if role.is_empty() || !allowed.iter().any(|r| r == &role) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "error": "Role tidak valid untuk Auth App ini." })),
        );
    }

    let name = body.get("name").and_then(|v| v.as_str()).unwrap_or("").trim();
    let email = body.get("email").and_then(|v| v.as_str()).unwrap_or("").trim().to_ascii_lowercase();
    let password = body.get("password").and_then(|v| v.as_str()).unwrap_or("");
    let phone = body.get("phone").and_then(|v| v.as_str()).map(|s| s.trim().to_string());

    if name.is_empty() || email.is_empty() || password.len() < 8 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "error": "name, email, password (min 8) wajib diisi." })),
        );
    }

    let hash = match jwt_auth::hash_password(password) {
        Ok(h) => h,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "success": false, "error": e }))),
    };
    let uid = Uuid::new_v4().to_string();

    if let Err(e) = sqlx::query(
        "INSERT INTO sch_sync.users (id, app_id, user_type, role, name, email, password_hash, phone, is_active) VALUES ($1,$2,'STAFF',$3,$4,$5,$6,$7,TRUE)",
    )
    .bind(&uid)
    .bind(&app.id)
    .bind(&role)
    .bind(name)
    .bind(&email)
    .bind(&hash)
    .bind(phone.as_deref())
    .execute(&state.pg)
    .await
    {
        return (StatusCode::CONFLICT, Json(json!({ "success": false, "error": e.to_string() })));
    }

    (
        StatusCode::CREATED,
        Json(json!({
            "success": true,
            "message": "Registrasi staff berhasil",
            "user": {
                "id": uid,
                "appId": app.id,
                "name": name,
                "email": email,
                "role": role,
                "userType": "STAFF",
                "phone": phone
            }
        })),
    )
}

pub(super) async fn login_default(state: State<AppState>, body: Json<Value>) -> impl IntoResponse {
    login_impl(&state, "bengkel-kim3", body.0).await
}
pub(super) async fn login_app(
    state: State<AppState>,
    Path(app_id): Path<String>,
    body: Json<Value>,
) -> impl IntoResponse {
    login_impl(&state, &app_id, body.0).await
}

pub(super) async fn login_impl(state: &AppState, app_id: &str, body: Value) -> (StatusCode, Json<Value>) {
    let app = match super::apps::load_auth_app(&state.pg, app_id).await {
        Ok(a) if a.is_active => a,
        Ok(_) => return (StatusCode::NOT_FOUND, Json(json!({ "success": false, "error": "Aplikasi tidak aktif." }))),
        Err(e) => return e,
    };
    let email = body.get("email").and_then(|v| v.as_str()).unwrap_or("").trim();
    let password = body.get("password").and_then(|v| v.as_str()).unwrap_or("");
    if email.is_empty() || password.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "error": "email dan password wajib diisi." })),
        );
    }

    let row = match sqlx::query(
        "SELECT id, user_type, role, company_id, name, email, password_hash, is_active FROM sch_sync.users WHERE LOWER(app_id) = LOWER($1) AND LOWER(email) = LOWER($2)",
    )
    .bind(&app.id)
    .bind(email)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(r)) => r,
        Ok(None) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "success": false, "error": "Email atau password salah." })),
            )
        }
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "success": false, "error": e.to_string() }))),
    };

    let stored_hash: String = row.try_get("password_hash").unwrap_or_default();
    if !jwt_auth::verify_password(password, &stored_hash) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "success": false, "error": "Email atau password salah." })),
        );
    }
    let active: bool = row.try_get("is_active").unwrap_or(true);
    if !active {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "success": false, "error": "Akun dinonaktifkan." })),
        );
    }

    let uid: String = row.try_get("id").unwrap_or_default();
    let utype: String = row.try_get("user_type").unwrap_or_default();
    let role: String = row.try_get("role").unwrap_or_default();
    let cid: Option<String> = row.try_get("company_id").ok().flatten();
    let name: String = row.try_get("name").unwrap_or_default();
    let db_email: String = row.try_get("email").unwrap_or_default();

    match jwt_auth::issue_app_token_pair(
        &state.pg,
        &state.config.jwt_secret,
        &uid,
        &app.id,
        &role,
        &utype,
        cid.as_deref(),
        &db_email,
        &name,
        app.access_token_ttl_minutes as i64,
        app.refresh_token_ttl_days as i64,
    )
    .await
    {
        Ok(pair) => (
            StatusCode::OK,
            Json(json!({
                "accessToken": pair.access_token,
                "refreshToken": pair.refresh_token,
                "expiresIn": pair.expires_in,
                "user": pair.user
            })),
        ),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "success": false, "error": e }))),
    }
}

pub(super) async fn refresh_default(state: State<AppState>, body: Json<Value>) -> impl IntoResponse {
    refresh_impl(&state, "bengkel-kim3", body.0).await
}
pub(super) async fn refresh_app(
    state: State<AppState>,
    Path(app_id): Path<String>,
    body: Json<Value>,
) -> impl IntoResponse {
    refresh_impl(&state, &app_id, body.0).await
}

pub(super) async fn refresh_impl(state: &AppState, app_id: &str, body: Value) -> (StatusCode, Json<Value>) {
    let raw_rt = body
        .get("refreshToken")
        .or_else(|| body.get("refresh_token"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();
    if raw_rt.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "error": "refreshToken wajib diisi." })));
    }
    let app = match super::apps::load_auth_app(&state.pg, app_id).await {
        Ok(a) if a.is_active => a,
        Ok(_) => return (StatusCode::NOT_FOUND, Json(json!({ "success": false, "error": "Aplikasi tidak aktif." }))),
        Err(e) => return e,
    };
    let hash = jwt_auth::sha256_hex(raw_rt);
    let rt_row = match sqlx::query(
        "SELECT id, user_id, expires_at, revoked FROM sch_sync.refresh_tokens WHERE token_hash = $1 AND LOWER(app_id) = LOWER($2)",
    )
    .bind(&hash)
    .bind(&app.id)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(r)) => r,
        _ => return (StatusCode::UNAUTHORIZED, Json(json!({ "success": false, "error": "Refresh token tidak valid" }))),
    };

    let rt_id: String = rt_row.try_get("id").unwrap_or_default();
    let uid: String = rt_row.try_get("user_id").unwrap_or_default();
    let revoked: bool = rt_row.try_get("revoked").unwrap_or(false);
    let exp: NaiveDateTime = rt_row.try_get("expires_at").unwrap_or_else(|_| Utc::now().naive_utc());
    if revoked {
        let _ = sqlx::query("UPDATE sch_sync.refresh_tokens SET revoked = TRUE WHERE user_id = $1")
            .bind(&uid)
            .execute(&state.pg)
            .await;
        return (StatusCode::UNAUTHORIZED, Json(json!({ "success": false, "error": "Refresh token reuse detected" })));
    }
    if exp < Utc::now().naive_utc() {
        return (StatusCode::UNAUTHORIZED, Json(json!({ "success": false, "error": "Refresh token expired" })));
    }

    let urow = match sqlx::query(
        "SELECT user_type, role, company_id, name, email, is_active FROM sch_sync.users WHERE id = $1",
    )
    .bind(&uid)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(u)) => u,
        _ => return (StatusCode::UNAUTHORIZED, Json(json!({ "success": false, "error": "User not found" }))),
    };
    if !urow.try_get::<bool, _>("is_active").unwrap_or(true) {
        return (StatusCode::UNAUTHORIZED, Json(json!({ "success": false, "error": "Akun dinonaktifkan." })));
    }

    let utype: String = urow.try_get("user_type").unwrap_or_default();
    let role: String = urow.try_get("role").unwrap_or_default();
    let cid: Option<String> = urow.try_get("company_id").ok().flatten();
    let name: String = urow.try_get("name").unwrap_or_default();
    let email: String = urow.try_get("email").unwrap_or_default();

    let pair = match jwt_auth::issue_app_token_pair(
        &state.pg,
        &state.config.jwt_secret,
        &uid,
        &app.id,
        &role,
        &utype,
        cid.as_deref(),
        &email,
        &name,
        app.access_token_ttl_minutes as i64,
        app.refresh_token_ttl_days as i64,
    )
    .await
    {
        Ok(p) => p,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "success": false, "error": e }))),
    };

    let _ = sqlx::query("UPDATE sch_sync.refresh_tokens SET revoked = TRUE WHERE id = $1")
        .bind(&rt_id)
        .execute(&state.pg)
        .await;

    (
        StatusCode::OK,
        Json(json!({
            "accessToken": pair.access_token,
            "refreshToken": pair.refresh_token,
            "expiresIn": pair.expires_in,
            "user": pair.user
        })),
    )
}

pub(super) async fn logout_default(state: State<AppState>, body: Option<Json<Value>>) -> impl IntoResponse {
    logout_impl(&state, body.map(|b| b.0)).await
}
pub(super) async fn logout_app(
    state: State<AppState>,
    Path(_app_id): Path<String>,
    body: Option<Json<Value>>,
) -> impl IntoResponse {
    logout_impl(&state, body.map(|b| b.0)).await
}

pub(super) async fn logout_impl(state: &AppState, body: Option<Value>) -> impl IntoResponse {
    if let Some(b) = body {
        if let Some(rt) = b.get("refreshToken").or_else(|| b.get("refresh_token")).and_then(|v| v.as_str()) {
            let hash = jwt_auth::sha256_hex(rt.trim());
            let _ = sqlx::query("UPDATE sch_sync.refresh_tokens SET revoked = TRUE WHERE token_hash = $1")
                .bind(&hash)
                .execute(&state.pg)
                .await;
        }
    }
    (StatusCode::OK, Json(json!({ "success": true, "message": "Logout berhasil" })))
}

pub(super) async fn me_default(state: State<AppState>, headers: HeaderMap) -> impl IntoResponse {
    me_impl(&state, "bengkel-kim3", &headers).await
}
pub(super) async fn me_app(
    state: State<AppState>,
    Path(app_id): Path<String>,
    headers: HeaderMap,
) -> impl IntoResponse {
    me_impl(&state, &app_id, &headers).await
}

pub(super) async fn me_impl(state: &AppState, app_id: &str, headers: &HeaderMap) -> (StatusCode, Json<Value>) {
    let claims = match extract_bearer_claims(headers, &state.config.jwt_secret) {
        Ok(c) => c,
        Err(e) => return e,
    };
    let tok_app = claims.get("appId").and_then(|v| v.as_str()).unwrap_or("");
    if !tok_app.eq_ignore_ascii_case(app_id) {
        return (StatusCode::FORBIDDEN, Json(json!({ "success": false, "error": "Token tidak valid untuk aplikasi ini" })));
    }
    let uid = claims.get("sub").and_then(|v| v.as_str()).unwrap_or("");
    let urow = match sqlx::query(
        "SELECT id, app_id, name, email, role, user_type, company_id, phone, is_active, created_at FROM sch_sync.users WHERE id = $1",
    )
    .bind(uid)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(r)) => r,
        _ => return (StatusCode::NOT_FOUND, Json(json!({ "success": false, "error": "User not found" }))),
    };
    let cid: Option<String> = urow.try_get("company_id").ok().flatten();
    let company_val = if let Some(ref c) = cid {
        sqlx::query("SELECT id, app_id, name, phone, email, address, created_at FROM sch_sync.companies WHERE id = $1")
            .bind(c)
            .fetch_optional(&state.pg)
            .await
            .ok()
            .flatten()
            .map(|cr| {
                json!({
                    "id": cr.try_get::<String, _>("id").unwrap_or_default(),
                    "appId": cr.try_get::<String, _>("app_id").unwrap_or_default(),
                    "name": cr.try_get::<String, _>("name").unwrap_or_default(),
                    "phone": cr.try_get::<Option<String>, _>("phone").ok().flatten(),
                    "email": cr.try_get::<Option<String>, _>("email").ok().flatten(),
                    "address": cr.try_get::<Option<String>, _>("address").ok().flatten(),
                    "createdAt": cr.try_get::<Option<NaiveDateTime>, _>("created_at").ok().flatten()
                })
            })
    } else {
        None
    };

    (
        StatusCode::OK,
        Json(json!({
            "id": urow.try_get::<String, _>("id").unwrap_or_default(),
            "appId": urow.try_get::<String, _>("app_id").unwrap_or_default(),
            "name": urow.try_get::<String, _>("name").unwrap_or_default(),
            "email": urow.try_get::<String, _>("email").unwrap_or_default(),
            "role": urow.try_get::<String, _>("role").unwrap_or_default(),
            "userType": urow.try_get::<String, _>("user_type").unwrap_or_default(),
            "companyId": cid,
            "phone": urow.try_get::<Option<String>, _>("phone").ok().flatten(),
            "isActive": urow.try_get::<bool, _>("is_active").unwrap_or(true),
            "createdAt": urow.try_get::<Option<NaiveDateTime>, _>("created_at").ok().flatten(),
            "company": company_val
        })),
    )
}

pub(super) async fn change_password_default(
    state: State<AppState>,
    headers: HeaderMap,
    body: Json<Value>,
) -> impl IntoResponse {
    change_password_impl(&state, &headers, body.0).await
}
pub(super) async fn change_password_app(
    state: State<AppState>,
    Path(app_id): Path<String>,
    headers: HeaderMap,
    body: Json<Value>,
) -> impl IntoResponse {
    let app = match super::apps::load_auth_app(&state.pg, &app_id).await {
        Ok(a) if a.is_active => a,
        _ => return (StatusCode::NOT_FOUND, Json(json!({ "success": false, "error": "Aplikasi tidak ditemukan atau tidak aktif." }))),
    };
    if let Ok(claims) = extract_bearer_claims(&headers, &state.config.jwt_secret) {
        if let Some(tok_app) = claims.get("appId").and_then(|v| v.as_str()) {
            if !tok_app.is_empty() && tok_app != app.id {
                return (StatusCode::FORBIDDEN, Json(json!({ "success": false, "error": "Token tidak cocok dengan aplikasi ini." })));
            }
        }
    }
    change_password_impl(&state, &headers, body.0).await
}

pub(super) async fn change_password_impl(
    state: &AppState,
    headers: &HeaderMap,
    body: Value,
) -> (StatusCode, Json<Value>) {
    let claims = match extract_bearer_claims(headers, &state.config.jwt_secret) {
        Ok(c) => c,
        Err(e) => return e,
    };
    let uid = claims.get("sub").and_then(|v| v.as_str()).unwrap_or("");
    let cur_pw = body.get("currentPassword").and_then(|v| v.as_str()).unwrap_or("");
    let new_pw = body.get("newPassword").and_then(|v| v.as_str()).unwrap_or("");
    if cur_pw.is_empty() || new_pw.len() < 8 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "error": "currentPassword & newPassword (min 8 karakter) wajib diisi." })),
        );
    }
    let stored: String = sqlx::query_scalar("SELECT password_hash FROM sch_sync.users WHERE id = $1")
        .bind(uid)
        .fetch_optional(&state.pg)
        .await
        .ok()
        .flatten()
        .unwrap_or_default();
    if !jwt_auth::verify_password(cur_pw, &stored) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "error": "Password saat ini salah." })),
        );
    }
    let new_hash = match jwt_auth::hash_password(new_pw) {
        Ok(h) => h,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "success": false, "error": e }))),
    };
    let _ = sqlx::query("UPDATE sch_sync.users SET password_hash = $2, updated_at = NOW() WHERE id = $1")
        .bind(uid)
        .bind(&new_hash)
        .execute(&state.pg)
        .await;
    let _ = sqlx::query("UPDATE sch_sync.refresh_tokens SET revoked = TRUE WHERE user_id = $1")
        .bind(uid)
        .execute(&state.pg)
        .await;

    (
        StatusCode::OK,
        Json(json!({
            "success": true,
            "message": "Password berhasil diperbarui. Silakan login kembali dengan password baru."
        })),
    )
}
