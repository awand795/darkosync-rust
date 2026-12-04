use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use chrono::{Duration as ChronoDuration, Utc};
use jsonwebtoken::{decode, encode, Algorithm, DecodingKey, EncodingKey, Header, Validation};
use rand::RngCore;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use uuid::Uuid;

pub fn signing_key_bytes(secret: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(secret.as_bytes());
    let res = hasher.finalize();
    let mut key = [0u8; 32];
    key.copy_from_slice(&res);
    key
}

pub fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    hex::encode(hasher.finalize())
}

pub fn generate_refresh_token_raw() -> String {
    let mut buf = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut buf);
    format!("{}-{}", Uuid::new_v4(), URL_SAFE_NO_PAD.encode(buf))
}

pub fn hash_password(plain: &str) -> Result<String, String> {
    bcrypt::hash(plain, 10).map_err(|e| format!("BCrypt hash error: {e}"))
}

pub fn verify_password(plain: &str, stored_hash: &str) -> bool {
    let h = stored_hash.trim();
    if h.starts_with("$2a$") || h.starts_with("$2b$") || h.starts_with("$2y$") {
        bcrypt::verify(plain, h).unwrap_or(false)
    } else {
        plain == h
    }
}

pub fn encode_claims(claims: &Map<String, Value>, jwt_secret: &str) -> Result<String, String> {
    let key = signing_key_bytes(jwt_secret);
    encode(
        &Header::new(Algorithm::HS256),
        &Value::Object(claims.clone()),
        &EncodingKey::from_secret(&key),
    )
    .map_err(|e| format!("JWT encode error: {e}"))
}

pub fn validate_access_token(token: &str, jwt_secret: &str) -> Result<Map<String, Value>, String> {
    let key = signing_key_bytes(jwt_secret);
    let mut val = Validation::new(Algorithm::HS256);
    val.validate_exp = true;
    val.required_spec_claims.clear();
    let data = decode::<Map<String, Value>>(token.trim(), &DecodingKey::from_secret(&key), &val)
        .map_err(|e| format!("Token tidak valid atau kadaluarsa: {e}"))?;
    Ok(data.claims)
}

#[derive(Clone, Debug)]
pub struct TokenPair {
    pub access_token: String,
    pub refresh_token: String,
    pub expires_in: i64,
    pub user: Value,
}

pub async fn issue_app_token_pair(
    pg: &PgPool,
    jwt_secret: &str,
    user_id: &str,
    app_id: &str,
    role: &str,
    user_type: &str,
    company_id: Option<&str>,
    email: &str,
    name: &str,
    access_ttl_mins: i64,
    refresh_ttl_days: i64,
) -> Result<TokenPair, String> {
    let now = Utc::now().timestamp();
    let ttl_secs = access_ttl_mins.max(1) * 60;
    let mut claims = Map::new();
    claims.insert("sub".into(), Value::String(user_id.to_string()));
    claims.insert("appId".into(), Value::String(app_id.to_string()));
    claims.insert("role".into(), Value::String(role.to_string()));
    claims.insert("userType".into(), Value::String(user_type.to_string()));
    if let Some(cid) = company_id {
        claims.insert("companyId".into(), Value::String(cid.to_string()));
    }
    claims.insert("email".into(), Value::String(email.to_string()));
    claims.insert("name".into(), Value::String(name.to_string()));
    claims.insert("iat".into(), json!(now));
    claims.insert("exp".into(), json!(now + ttl_secs));

    let access_token = encode_claims(&claims, jwt_secret)?;
    let raw_refresh = generate_refresh_token_raw();
    let token_hash = sha256_hex(&raw_refresh);
    let rt_id = Uuid::new_v4().to_string();
    let expires_at = (Utc::now() + ChronoDuration::days(refresh_ttl_days.max(1))).naive_utc();

    sqlx::query(
        r#"
        INSERT INTO sch_sync.refresh_tokens (id, app_id, user_id, token_hash, expires_at, revoked)
        VALUES ($1, $2, $3, $4, $5, FALSE)
        "#,
    )
    .bind(&rt_id)
    .bind(app_id)
    .bind(user_id)
    .bind(&token_hash)
    .bind(expires_at)
    .execute(pg)
    .await
    .map_err(|e| format!("{e}"))?;

    let mut user_obj = json!({
        "id": user_id,
        "appId": app_id,
        "name": name,
        "email": email,
        "role": role,
        "userType": user_type,
        "companyId": company_id
    });
    if company_id.is_none() {
        user_obj.as_object_mut().map(|m| m.insert("companyId".into(), Value::Null));
    }

    Ok(TokenPair {
        access_token,
        refresh_token: raw_refresh,
        expires_in: ttl_secs,
        user: user_obj,
    })
}

pub async fn issue_dynamic_token_pair(
    pg: &PgPool,
    jwt_secret: &str,
    user_row: &Map<String, Value>,
    required_app_id: Option<&str>,
    access_ttl_mins: i64,
    refresh_ttl_days: i64,
) -> Result<TokenPair, String> {
    let app_id = required_app_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("api-builder");

    let user_id = user_row
        .get("id")
        .or_else(|| user_row.get("user_id"))
        .map(scalar_to_str)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    let role = user_row
        .get("role")
        .map(scalar_to_str)
        .unwrap_or_else(|| "USER".to_string());
    let company_id = user_row
        .get("companyId")
        .or_else(|| user_row.get("company_id"))
        .map(scalar_to_str);
    let email = user_row.get("email").map(scalar_to_str).unwrap_or_default();
    let name = user_row
        .get("name")
        .or_else(|| user_row.get("nama"))
        .or_else(|| user_row.get("username"))
        .map(scalar_to_str)
        .unwrap_or_default();

    let now = Utc::now().timestamp();
    let ttl_secs = access_ttl_mins.max(1) * 60;
    let mut claims = Map::new();
    claims.insert("sub".into(), Value::String(user_id.clone()));
    claims.insert("appId".into(), Value::String(app_id.to_string()));
    claims.insert("role".into(), Value::String(role.clone()));
    if let Some(cid) = &company_id {
        if !cid.is_empty() {
            claims.insert("companyId".into(), Value::String(cid.clone()));
        }
    }
    claims.insert("email".into(), Value::String(email));
    claims.insert("name".into(), Value::String(name));
    for (k, v) in user_row {
        let lower = k.to_ascii_lowercase();
        if v.is_null() || lower.contains("password") || lower.contains("secret") || lower.contains("hash") {
            continue;
        }
        claims.entry(k.clone()).or_insert_with(|| v.clone());
    }
    claims.insert("iat".into(), json!(now));
    claims.insert("exp".into(), json!(now + ttl_secs));

    let access_token = encode_claims(&claims, jwt_secret)?;
    let raw_refresh = generate_refresh_token_raw();
    let token_hash = sha256_hex(&raw_refresh);
    let rt_id = Uuid::new_v4().to_string();
    let expires_at = (Utc::now() + ChronoDuration::days(refresh_ttl_days.max(1))).naive_utc();
    let meta_json = Value::Object(user_row.clone()).to_string();

    sqlx::query(
        r#"
        INSERT INTO sch_sync.refresh_tokens (id, app_id, user_id, token_hash, expires_at, revoked, user_metadata)
        VALUES ($1, $2, $3, $4, $5, FALSE, $6)
        "#,
    )
    .bind(&rt_id)
    .bind(app_id)
    .bind(&user_id)
    .bind(&token_hash)
    .bind(expires_at)
    .bind(&meta_json)
    .execute(pg)
    .await
    .map_err(|e| format!("{e}"))?;

    Ok(TokenPair {
        access_token,
        refresh_token: raw_refresh,
        expires_in: ttl_secs,
        user: Value::Object(user_row.clone()),
    })
}

pub async fn refresh_dynamic_token(
    pg: &PgPool,
    jwt_secret: &str,
    raw_refresh: &str,
    required_app_id: Option<&str>,
) -> Result<TokenPair, (u16, String)> {
    let token_hash = sha256_hex(raw_refresh.trim());
    let row = sqlx::query(
        "SELECT id, app_id, user_id, expires_at, revoked, user_metadata FROM sch_sync.refresh_tokens WHERE token_hash = $1",
    )
    .bind(&token_hash)
    .fetch_optional(pg)
    .await
    .map_err(|e| (500u16, format!("{e}")))?
    .ok_or_else(|| (401u16, "Refresh token tidak ditemukan.".to_string()))?;

    let rt_id: String = row.try_get("id").unwrap_or_default();
    let app_id: String = row.try_get("app_id").unwrap_or_default();
    let user_id: String = row.try_get("user_id").unwrap_or_default();
    let revoked: bool = row.try_get("revoked").unwrap_or(false);
    let expires_at: chrono::NaiveDateTime = row
        .try_get("expires_at")
        .unwrap_or_else(|_| Utc::now().naive_utc());
    let user_meta: Option<String> = row.try_get("user_metadata").ok().flatten();

    if revoked {
        let _ = sqlx::query("UPDATE sch_sync.refresh_tokens SET revoked = TRUE WHERE user_id = $1")
            .bind(&user_id)
            .execute(pg)
            .await;
        return Err((401, "Refresh token sudah digunakan / dicabut (reuse detected).".to_string()));
    }
    if expires_at < Utc::now().naive_utc() {
        return Err((401, "Refresh token sudah kadaluarsa.".to_string()));
    }
    if let Some(req_app) = required_app_id.map(str::trim).filter(|s| !s.is_empty()) {
        if !app_id.eq_ignore_ascii_case(req_app) {
            return Err((403, "Refresh token bukan untuk aplikasi ini.".to_string()));
        }
    }

    let user_row: Map<String, Value> = user_meta
        .as_deref()
        .and_then(|s| serde_json::from_str::<Map<String, Value>>(s).ok())
        .unwrap_or_else(|| {
            let mut m = Map::new();
            m.insert("id".into(), Value::String(user_id.clone()));
            m
        });

    let new_pair = issue_dynamic_token_pair(
        pg,
        jwt_secret,
        &user_row,
        Some(&app_id),
        15,
        30,
    )
    .await
    .map_err(|e| (500u16, e))?;

    let new_hash = sha256_hex(&new_pair.refresh_token);
    let new_id: Option<String> = sqlx::query_scalar("SELECT id FROM sch_sync.refresh_tokens WHERE token_hash = $1")
        .bind(&new_hash)
        .fetch_optional(pg)
        .await
        .ok()
        .flatten();
    let _ = sqlx::query(
        "UPDATE sch_sync.refresh_tokens SET revoked = TRUE, replaced_by = $2 WHERE id = $1",
    )
    .bind(&rt_id)
    .bind(new_id.as_deref())
    .execute(pg)
    .await;

    Ok(new_pair)
}

fn scalar_to_str(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}
