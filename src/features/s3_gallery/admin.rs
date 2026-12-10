use axum::{
    extract::{Multipart, Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post, put},
    Json, Router,
};
use rand::Rng;
use serde::Deserialize;
use uuid::Uuid;

use crate::features::AppState;
use crate::infra::s3_service::{split_folder_and_file, S3ApiToken, S3Profile};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProfileInput {
    pub id: Option<String>,
    pub name: Option<String>,
    pub access_key: Option<String>,
    pub secret_key: Option<String>,
    pub region: Option<String>,
    pub endpoint_url: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BucketsQuery {
    pub profile_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ObjectsQuery {
    pub profile_id: String,
    pub bucket: String,
    #[serde(default)]
    pub prefix: String,
    #[serde(default)]
    pub month: String,
    #[serde(default)]
    pub date: String,
    #[serde(default)]
    pub include_subfolders: bool,
    #[serde(default)]
    pub continuation_token: String,
    pub max_keys: Option<usize>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DownloadQuery {
    pub profile_id: String,
    pub bucket: String,
    pub key: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KeysBody {
    pub profile_id: String,
    pub bucket: String,
    #[serde(default)]
    pub keys: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenInput {
    pub name: Option<String>,
    pub profile_id: Option<String>,
    pub bucket: Option<String>,
    pub base_prefix: Option<String>,
    pub allow_get: Option<bool>,
    pub allow_upload: Option<bool>,
    pub allow_delete: Option<bool>,
    pub active: Option<bool>,
}

#[derive(Deserialize)]
pub struct UpdateTokenQuery {
    #[serde(default)]
    pub regenerate: bool,
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/s3/profiles", get(list_profiles).post(create_profile))
        .route("/api/s3/profiles/:id", put(update_profile).delete(delete_profile))
        .route("/api/s3/profiles/test", post(test_profile))
        .route("/api/s3/buckets", get(list_buckets))
        .route("/api/s3/objects", get(list_objects))
        .route("/api/s3/objects/upload", post(upload_objects))
        .route("/api/s3/objects/download", get(download_single))
        .route("/api/s3/objects/download-zip", post(download_zip))
        .route("/api/s3/objects/delete", post(delete_objects))
        .route("/api/s3/tokens", get(list_tokens).post(create_token))
        .route("/api/s3/tokens/:id", put(update_token).delete(delete_token))
}

fn sanitize_profile(mut p: S3Profile) -> S3Profile {
    p.has_secret = !p.secret_key.is_empty();
    p.secret_key = "********".to_string();
    p
}

pub async fn find_profile(state: &AppState, id: &str) -> Result<S3Profile, String> {
    let row = sqlx::query_as::<_, S3Profile>(
        "SELECT id, name, access_key, secret_key, region, endpoint_url, TRUE AS has_secret FROM s3_profiles WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(&state.pg)
    .await
    .map_err(|e| format!("{e}"))?;

    row.ok_or_else(|| format!("S3 Profile tidak ditemukan: {id}"))
}

async fn list_profiles(State(state): State<AppState>) -> impl IntoResponse {
    let rows = sqlx::query_as::<_, S3Profile>(
        "SELECT id, name, access_key, secret_key, region, endpoint_url, (secret_key <> '') AS has_secret FROM s3_profiles ORDER BY name ASC",
    )
    .fetch_all(&state.pg)
    .await;

    match rows {
        Ok(list) => {
            let clean: Vec<S3Profile> = list.into_iter().map(sanitize_profile).collect();
            (StatusCode::OK, Json(serde_json::json!(clean)))
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn create_profile(
    State(state): State<AppState>,
    Json(input): Json<ProfileInput>,
) -> impl IntoResponse {
    let name = input.name.unwrap_or_default().trim().to_string();
    let ak = input.access_key.unwrap_or_default().trim().to_string();
    let sk = input.secret_key.unwrap_or_default().trim().to_string();
    if name.is_empty() || ak.is_empty() || sk.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "Nama profile, Access Key, dan Secret Key wajib diisi." })),
        );
    }

    let id = format!("s3p-{}", &Uuid::new_v4().to_string()[..8]);
    let region = input
        .region
        .unwrap_or_else(|| "ap-southeast-1".to_string())
        .trim()
        .to_string();
    let region = if region.is_empty() {
        "ap-southeast-1".to_string()
    } else {
        region
    };
    let endpoint = input
        .endpoint_url
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let res = sqlx::query(
        "INSERT INTO s3_profiles (id, name, access_key, secret_key, region, endpoint_url) VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(&id)
    .bind(&name)
    .bind(&ak)
    .bind(&sk)
    .bind(&region)
    .bind(&endpoint)
    .execute(&state.pg)
    .await;

    match res {
        Ok(_) => match find_profile(&state, &id).await {
            Ok(p) => (StatusCode::OK, Json(serde_json::json!(sanitize_profile(p)))),
            Err(e) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": e })),
            ),
        },
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn update_profile(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<ProfileInput>,
) -> impl IntoResponse {
    let existing = match find_profile(&state, &id).await {
        Ok(p) => p,
        Err(_) => return (StatusCode::NOT_FOUND, Json(serde_json::json!({ "error": "Not found" }))),
    };

    let name = input
        .name
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or(existing.name);
    let ak = input
        .access_key
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or(existing.access_key);
    let sk = match input.secret_key {
        Some(s) if !s.trim().is_empty() && s.trim() != "********" => s.trim().to_string(),
        _ => existing.secret_key,
    };
    let region = input
        .region
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or(existing.region);
    let endpoint = input
        .endpoint_url
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let res = sqlx::query(
        "UPDATE s3_profiles SET name = $1, access_key = $2, secret_key = $3, region = $4, endpoint_url = $5, updated_at = CURRENT_TIMESTAMP WHERE id = $6",
    )
    .bind(&name)
    .bind(&ak)
    .bind(&sk)
    .bind(&region)
    .bind(&endpoint)
    .bind(&id)
    .execute(&state.pg)
    .await;

    match res {
        Ok(_) => match find_profile(&state, &id).await {
            Ok(p) => (StatusCode::OK, Json(serde_json::json!(sanitize_profile(p)))),
            Err(e) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": e })),
            ),
        },
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn delete_profile(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM s3_profiles WHERE id = $1")
        .bind(&id)
        .execute(&state.pg)
        .await;
    (StatusCode::OK, Json(serde_json::json!({ "success": true })))
}

async fn test_profile(
    State(state): State<AppState>,
    Json(input): Json<ProfileInput>,
) -> impl IntoResponse {
    let mut ak = input.access_key.unwrap_or_default().trim().to_string();
    let mut sk = input.secret_key.unwrap_or_default().trim().to_string();
    if (sk.is_empty() || sk == "********") && input.id.as_deref().is_some_and(|s| !s.is_empty()) {
        if let Ok(existing) = find_profile(&state, input.id.as_deref().unwrap()).await {
            sk = existing.secret_key;
            if ak.is_empty() {
                ak = existing.access_key;
            }
        }
    }

    let prof = S3Profile {
        id: input.id.unwrap_or_default(),
        name: input.name.unwrap_or_default(),
        access_key: ak,
        secret_key: sk,
        region: input
            .region
            .unwrap_or_else(|| "ap-southeast-1".to_string())
            .trim()
            .to_string(),
        endpoint_url: input.endpoint_url,
        has_secret: true,
    };

    match state.s3.list_buckets(&prof).await {
        Ok(buckets) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "success": true,
                "bucketCount": buckets.len(),
                "buckets": buckets
            })),
        ),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "success": false, "error": e })),
        ),
    }
}

async fn list_buckets(
    State(state): State<AppState>,
    Query(q): Query<BucketsQuery>,
) -> impl IntoResponse {
    let prof = match find_profile(&state, &q.profile_id).await {
        Ok(p) => p,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": e })),
            )
        }
    };
    match state.s3.list_buckets(&prof).await {
        Ok(list) => (StatusCode::OK, Json(serde_json::json!(list))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e })),
        ),
    }
}

async fn list_objects(
    State(state): State<AppState>,
    Query(q): Query<ObjectsQuery>,
) -> impl IntoResponse {
    let prof = match find_profile(&state, &q.profile_id).await {
        Ok(p) => p,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": e })),
            )
        }
    };
    match state
        .s3
        .list_gallery_objects(
            &prof,
            &q.bucket,
            &q.prefix,
            &q.month,
            &q.date,
            q.include_subfolders,
            &q.continuation_token,
            q.max_keys.unwrap_or(200),
        )
        .await
    {
        Ok(res) => (StatusCode::OK, Json(res)),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e })),
        ),
    }
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct UploadQuery {
    profile_id: Option<String>,
    bucket: Option<String>,
    prefix: Option<String>,
    overwrite: Option<bool>,
}

async fn upload_objects(
    State(state): State<AppState>,
    Query(uq): Query<UploadQuery>,
    mut multipart: Multipart,
) -> impl IntoResponse {
    let mut profile_id = uq.profile_id.unwrap_or_default();
    let mut bucket = uq.bucket.unwrap_or_default();
    let mut prefix = uq.prefix.unwrap_or_default();
    let mut overwrite = uq.overwrite.unwrap_or(false);
    let mut files: Vec<(String, Option<String>, Vec<u8>)> = Vec::new();
    let mut rel_paths: Vec<String> = Vec::new();

    while let Ok(Some(field)) = multipart.next_field().await {
        let name = field.name().unwrap_or("").to_string();
        if name == "files" {
            let file_name = field.file_name().unwrap_or("file.bin").to_string();
            let ct = field.content_type().map(|s| s.to_string());
            if let Ok(bytes) = field.bytes().await {
                files.push((file_name, ct, bytes.to_vec()));
            }
        } else if let Ok(txt) = field.text().await {
            match name.as_str() {
                "profileId" => profile_id = txt,
                "bucket" => bucket = txt,
                "prefix" => prefix = txt,
                "overwrite" => overwrite = txt.eq_ignore_ascii_case("true"),
                "relativePaths" | "relativePath" => rel_paths.push(txt),
                _ => {}
            }
        }
    }

    if files.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "Tidak ada file yang dipilih." })),
        );
    }

    let prof = match find_profile(&state, &profile_id).await {
        Ok(p) => p,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": e })),
            )
        }
    };

    let mut uploaded = Vec::new();
    let mut errors = Vec::new();
    for (idx, (fname, ct, bytes)) in files.into_iter().enumerate() {
        let raw_rel = rel_paths
            .get(idx)
            .map(String::as_str)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&fname);
        let (target_folder, clean_fname) = split_folder_and_file(&prefix, raw_rel);
        match state
            .s3
            .upload_bytes(&prof, &bucket, &target_folder, &clean_fname, bytes, ct.as_deref(), overwrite)
            .await
        {
            Ok(item) => uploaded.push(item),
            Err(e) => errors.push(serde_json::json!({ "fileName": raw_rel, "message": e })),
        }
    }

    (
        StatusCode::OK,
        Json(serde_json::json!({
            "uploadedCount": uploaded.len(),
            "uploaded": uploaded,
            "errors": errors
        })),
    )
}

async fn download_single(
    State(state): State<AppState>,
    Query(q): Query<DownloadQuery>,
) -> impl IntoResponse {
    let prof = match find_profile(&state, &q.profile_id).await {
        Ok(p) => p,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": e })),
            )
                .into_response()
        }
    };

    match state.s3.download_object(&prof, &q.bucket, &q.key).await {
        Ok((fname, ct, _, bytes)) => {
            let mut headers = HeaderMap::new();
            if let Ok(v) = ct.parse() {
                headers.insert(header::CONTENT_TYPE, v);
            }
            if let Ok(v) = format!("attachment; filename=\"{fname}\"").parse() {
                headers.insert(header::CONTENT_DISPOSITION, v);
            }
            (StatusCode::OK, headers, bytes).into_response()
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e })),
        )
            .into_response(),
    }
}

async fn download_zip(
    State(state): State<AppState>,
    Json(body): Json<KeysBody>,
) -> impl IntoResponse {
    let prof = match find_profile(&state, &body.profile_id).await {
        Ok(p) => p,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": e })),
            )
                .into_response()
        }
    };

    match state.s3.build_zip(&prof, &body.bucket, &body.keys).await {
        Ok(zip_bytes) => {
            let mut headers = HeaderMap::new();
            headers.insert(header::CONTENT_TYPE, "application/zip".parse().unwrap());
            headers.insert(
                header::CONTENT_DISPOSITION,
                "attachment; filename=\"s3-gallery-photos.zip\""
                    .parse()
                    .unwrap(),
            );
            (StatusCode::OK, headers, zip_bytes).into_response()
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e })),
        )
            .into_response(),
    }
}

async fn delete_objects(
    State(state): State<AppState>,
    Json(body): Json<KeysBody>,
) -> impl IntoResponse {
    let prof = match find_profile(&state, &body.profile_id).await {
        Ok(p) => p,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": e })),
            )
        }
    };

    match state.s3.delete_objects(&prof, &body.bucket, &body.keys).await {
        Ok(res) => (StatusCode::OK, Json(res)),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e })),
        ),
    }
}

// â”€â”€â”€ API Tokens CRUD â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

fn generate_ds3_token() -> String {
    let mut bytes = [0u8; 24];
    rand::thread_rng().fill(&mut bytes);
    let mut s = String::from("ds3_");
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

async fn list_tokens(State(state): State<AppState>) -> impl IntoResponse {
    let rows = sqlx::query_as::<_, S3ApiToken>(
        "SELECT id, name, token, profile_id, bucket, base_prefix, allow_get, allow_upload, allow_delete, is_active FROM s3_api_tokens ORDER BY created_at DESC",
    )
    .fetch_all(&state.pg)
    .await;

    match rows {
        Ok(list) => (StatusCode::OK, Json(serde_json::json!(list))),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn create_token(
    State(state): State<AppState>,
    Json(input): Json<TokenInput>,
) -> impl IntoResponse {
    let name = input.name.unwrap_or_default().trim().to_string();
    let profile_id = input.profile_id.unwrap_or_default().trim().to_string();
    let bucket = input.bucket.unwrap_or_default().trim().to_string();
    if name.is_empty() || profile_id.is_empty() || bucket.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "Nama token, Profile S3, dan Bucket wajib diisi." })),
        );
    }

    let id = format!("s3t-{}", &Uuid::new_v4().to_string()[..8]);
    let token = generate_ds3_token();
    let base_prefix = input.base_prefix.unwrap_or_default().trim().to_string();
    let allow_get = input.allow_get.unwrap_or(true);
    let allow_upload = input.allow_upload.unwrap_or(true);
    let allow_delete = input.allow_delete.unwrap_or(true);
    let is_active = input.active.unwrap_or(true);

    let res = sqlx::query(
        "INSERT INTO s3_api_tokens (id, name, token, profile_id, bucket, base_prefix, allow_get, allow_upload, allow_delete, is_active) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
    )
    .bind(&id)
    .bind(&name)
    .bind(&token)
    .bind(&profile_id)
    .bind(&bucket)
    .bind(&base_prefix)
    .bind(allow_get)
    .bind(allow_upload)
    .bind(allow_delete)
    .bind(is_active)
    .execute(&state.pg)
    .await;

    match res {
        Ok(_) => {
            let row = sqlx::query_as::<_, S3ApiToken>(
                "SELECT id, name, token, profile_id, bucket, base_prefix, allow_get, allow_upload, allow_delete, is_active FROM s3_api_tokens WHERE id = $1",
            )
            .bind(&id)
            .fetch_one(&state.pg)
            .await;
            match row {
                Ok(t) => (StatusCode::OK, Json(serde_json::json!(t))),
                Err(e) => (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({ "error": e.to_string() })),
                ),
            }
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn update_token(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<UpdateTokenQuery>,
    Json(input): Json<TokenInput>,
) -> impl IntoResponse {
    let existing = sqlx::query_as::<_, S3ApiToken>(
        "SELECT id, name, token, profile_id, bucket, base_prefix, allow_get, allow_upload, allow_delete, is_active FROM s3_api_tokens WHERE id = $1",
    )
    .bind(&id)
    .fetch_optional(&state.pg)
    .await;

    let existing = match existing {
        Ok(Some(t)) => t,
        _ => return (StatusCode::NOT_FOUND, Json(serde_json::json!({ "error": "Not found" }))),
    };

    let next_token = if q.regenerate {
        generate_ds3_token()
    } else {
        existing.token
    };
    let name = input.name.unwrap_or(existing.name);
    let profile_id = input.profile_id.unwrap_or(existing.profile_id);
    let bucket = input.bucket.unwrap_or(existing.bucket);
    let base_prefix = input
        .base_prefix
        .or(existing.base_prefix)
        .unwrap_or_default()
        .trim()
        .to_string();
    let allow_get = input.allow_get.unwrap_or(existing.allow_get);
    let allow_upload = input.allow_upload.unwrap_or(existing.allow_upload);
    let allow_delete = input.allow_delete.unwrap_or(existing.allow_delete);
    let is_active = input.active.unwrap_or(existing.is_active);

    let res = sqlx::query(
        "UPDATE s3_api_tokens SET name = $1, token = $2, profile_id = $3, bucket = $4, base_prefix = $5, allow_get = $6, allow_upload = $7, allow_delete = $8, is_active = $9, updated_at = CURRENT_TIMESTAMP WHERE id = $10",
    )
    .bind(&name)
    .bind(&next_token)
    .bind(&profile_id)
    .bind(&bucket)
    .bind(&base_prefix)
    .bind(allow_get)
    .bind(allow_upload)
    .bind(allow_delete)
    .bind(is_active)
    .bind(&id)
    .execute(&state.pg)
    .await;

    match res {
        Ok(_) => {
            let row = sqlx::query_as::<_, S3ApiToken>(
                "SELECT id, name, token, profile_id, bucket, base_prefix, allow_get, allow_upload, allow_delete, is_active FROM s3_api_tokens WHERE id = $1",
            )
            .bind(&id)
            .fetch_one(&state.pg)
            .await;
            match row {
                Ok(t) => (StatusCode::OK, Json(serde_json::json!(t))),
                Err(e) => (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({ "error": e.to_string() })),
                ),
            }
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn delete_token(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM s3_api_tokens WHERE id = $1")
        .bind(&id)
        .execute(&state.pg)
        .await;
    (StatusCode::OK, Json(serde_json::json!({ "success": true })))
}

