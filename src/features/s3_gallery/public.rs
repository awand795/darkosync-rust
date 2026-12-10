use axum::{
    body::Bytes,
    extract::{FromRequest, Multipart, Query, Request, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use serde::Deserialize;

use super::admin::find_profile;
use crate::features::AppState;
use crate::infra::s3_service::{
    normalize_folder_prefix, sanitize_file_name, split_folder_and_file, S3ApiToken,
};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PhotoQuery {
    pub key: Option<String>,
    #[serde(default)]
    pub folder: String,
    pub file_name: Option<String>,
    pub token: Option<String>,
    #[serde(rename = "api_key")]
    pub api_key: Option<String>,
    pub raw: Option<bool>,
    pub format: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListQuery {
    #[serde(default)]
    pub folder: String,
    #[serde(default)]
    pub month: String,
    #[serde(default)]
    pub include_base64: bool,
    pub include_subfolders: Option<bool>,
    pub max_keys: Option<usize>,
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/s3/v1/upload", post(upload_photos))
        .route("/api/s3/v1/photo", get(get_single_photo).delete(delete_single_photo))
        .route("/api/s3/v1/get", post(get_photos_post))
        .route("/api/s3/v1/list", get(list_photos))
        .route("/api/s3/v1/delete", post(delete_photos))
}

async fn authenticate(state: &AppState, headers: &HeaderMap) -> Option<S3ApiToken> {
    authenticate_with_query(state, headers, None, None).await
}

async fn authenticate_with_query(
    state: &AppState,
    headers: &HeaderMap,
    query_token: Option<&str>,
    query_api_key: Option<&str>,
) -> Option<S3ApiToken> {
    let mut raw = None;
    if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
        let trimmed = auth.trim();
        if trimmed.len() > 7 && trimmed[..7].eq_ignore_ascii_case("bearer ") {
            raw = Some(trimmed[7..].trim().to_string());
        }
    }
    if raw.is_none() {
        if let Some(key) = headers.get("x-api-key").and_then(|v| v.to_str().ok()) {
            let trimmed = key.trim();
            if !trimmed.is_empty() {
                raw = Some(trimmed.to_string());
            }
        }
    }
    if raw.is_none() {
        if let Some(qt) = query_token.map(str::trim).filter(|s| !s.is_empty()) {
            raw = Some(qt.to_string());
        } else if let Some(qa) = query_api_key.map(str::trim).filter(|s| !s.is_empty()) {
            raw = Some(qa.to_string());
        }
    }
    let tok_str = raw?;
    let row = sqlx::query_as::<_, S3ApiToken>(
        "SELECT id, name, token, profile_id, bucket, base_prefix, allow_get, allow_upload, allow_delete, is_active FROM s3_api_tokens WHERE token = $1",
    )
    .bind(&tok_str)
    .fetch_optional(&state.pg)
    .await
    .ok()??;

    if row.is_active {
        Some(row)
    } else {
        None
    }
}

fn unauthorized() -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::UNAUTHORIZED,
        Json(serde_json::json!({ "success": false, "error": "Token API tidak valid atau tidak aktif." })),
    )
}

fn forbidden(action: &str) -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::FORBIDDEN,
        Json(serde_json::json!({ "success": false, "error": format!("Token ini tidak memiliki izin untuk aksi: {action}") })),
    )
}

fn combine_folder(base_prefix: Option<&str>, folder: &str) -> String {
    let base = normalize_folder_prefix(base_prefix.unwrap_or(""));
    let sub = normalize_folder_prefix(folder);
    format!("{base}{sub}")
}

fn resolve_key(
    token: &S3ApiToken,
    key_input: Option<&str>,
    folder_input: &str,
    file_name_input: Option<&str>,
) -> Result<String, String> {
    let base = normalize_folder_prefix(token.base_prefix.as_deref().unwrap_or(""));
    if let Some(k) = key_input.map(|s| s.trim()).filter(|s| !s.is_empty()) {
        let mut clean = k.replace('\\', "/").trim_start_matches('/').to_string();
        if clean.contains("..") {
            return Err("Key tidak valid.".to_string());
        }
        if !base.is_empty() && !clean.starts_with(&base) {
            clean = format!("{base}{clean}");
        }
        return Ok(clean);
    }
    let folder = combine_folder(token.base_prefix.as_deref(), folder_input);
    let fname = sanitize_file_name(file_name_input.unwrap_or(""));
    Ok(format!("{folder}{fname}"))
}

fn decode_base64_payload(raw: &str) -> Result<(Vec<u8>, Option<String>), String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("Data base64 kosong.".to_string());
    }
    let mut detected_ct = None;
    let payload = if trimmed.starts_with("data:") && trimmed.contains(',') {
        let comma = trimmed.find(',').unwrap();
        let header = &trimmed[5..comma];
        if let Some(semi) = header.find(';') {
            detected_ct = Some(header[..semi].trim().to_string());
        }
        &trimmed[comma + 1..]
    } else {
        trimmed
    };
    let compact: String = payload.chars().filter(|c| !c.is_whitespace()).collect();
    let bytes = STANDARD
        .decode(compact.as_bytes())
        .map_err(|e| format!("Base64 tidak valid: {e}"))?;
    Ok((bytes, detected_ct))
}

fn build_photo_json(key: &str, file_name: &str, ct: &str, lm: Option<String>, bytes: &[u8]) -> serde_json::Value {
    let b64 = STANDARD.encode(bytes);
    let folder = match key.rfind('/') {
        Some(idx) => &key[..=idx],
        None => "",
    };
    serde_json::json!({
        "key": key,
        "fileName": file_name,
        "folder": folder,
        "contentType": ct,
        "size": bytes.len(),
        "lastModified": lm,
        "base64": b64,
        "dataUri": format!("data:{ct};base64,{b64}")
    })
}

async fn upload_photos(
    State(state): State<AppState>,
    headers: HeaderMap,
    req: Request,
) -> Response {
    let Some(token) = authenticate(&state, &headers).await else {
        return unauthorized().into_response();
    };
    if !token.allow_upload {
        return forbidden("upload").into_response();
    }

    let prof = match find_profile(&state, &token.profile_id).await {
        Ok(p) => p,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "success": false, "error": e })),
            )
                .into_response();
        }
    };

    let is_multipart = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.to_ascii_lowercase().starts_with("multipart/form-data"));

    let mut uploaded = Vec::new();
    let mut errors = Vec::new();

    if is_multipart {
        let mut multipart = match Multipart::from_request(req, &state).await {
            Ok(m) => m,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({ "success": false, "error": format!("Multipart tidak valid: {e}") })),
                )
                    .into_response();
            }
        };
        let mut default_folder = String::new();
        let mut overwrite = false;
        let mut files: Vec<(String, Option<String>, Vec<u8>)> = Vec::new();
        let mut rel_paths: Vec<String> = Vec::new();

        while let Ok(Some(field)) = multipart.next_field().await {
            let name = field.name().unwrap_or("").to_string();
            if name == "files" || name == "file" {
                let file_name = field.file_name().unwrap_or("file.bin").to_string();
                let ct = field.content_type().map(|s| s.to_string());
                if let Ok(bytes) = field.bytes().await {
                    files.push((file_name, ct, bytes.to_vec()));
                }
            } else if let Ok(txt) = field.text().await {
                match name.as_str() {
                    "folder" | "prefix" => default_folder = txt,
                    "overwrite" => overwrite = txt.eq_ignore_ascii_case("true"),
                    "relativePaths" | "relativePath" => rel_paths.push(txt),
                    _ => {}
                }
            }
        }

        if files.is_empty() {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "success": false, "error": "Tidak ada file yang dikirim di field 'files'." })),
            )
                .into_response();
        }

        for (idx, (fname, ct, bytes)) in files.into_iter().enumerate() {
            let raw_rel = rel_paths
                .get(idx)
                .map(String::as_str)
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(&fname);
            let combined_base = combine_folder(token.base_prefix.as_deref(), &default_folder);
            let (target_folder, clean_fname) = split_folder_and_file(&combined_base, raw_rel);
            match state
                .s3
                .upload_bytes(&prof, &token.bucket, &target_folder, &clean_fname, bytes, ct.as_deref(), overwrite)
                .await
            {
                Ok(mut res) => {
                    if let Some(obj) = res.as_object_mut() {
                        obj.remove("url");
                    }
                    uploaded.push(res);
                }
                Err(e) => errors.push(serde_json::json!({ "fileName": raw_rel, "message": e })),
            }
        }
    } else {
        let raw_bytes = match Bytes::from_request(req, &state).await {
            Ok(b) => b,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({ "success": false, "error": format!("Body tidak valid: {e}") })),
                )
                    .into_response();
            }
        };
        let body: serde_json::Value = match serde_json::from_slice(&raw_bytes) {
            Ok(v) => v,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({ "success": false, "error": format!("JSON tidak valid: {e}") })),
                )
                    .into_response();
            }
        };

        let default_folder = body.get("folder").and_then(|v| v.as_str()).unwrap_or("");
        let default_overwrite = body.get("overwrite").and_then(|v| v.as_bool()).unwrap_or(false);

        let files_input: Vec<serde_json::Value> = if let Some(arr) = body.get("files").and_then(|v| v.as_array()) {
            arr.clone()
        } else if body.get("base64").is_some() {
            vec![body.clone()]
        } else {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "success": false,
                    "error": "Body harus berisi array 'files' atau field 'base64' & 'fileName'."
                })),
            )
                .into_response();
        };

        for f in files_input {
            let fname = f.get("fileName").and_then(|v| v.as_str()).unwrap_or("");
            let rel_path = f
                .get("relativePath")
                .and_then(|v| v.as_str())
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(fname);
            let raw_b64 = f.get("base64").and_then(|v| v.as_str()).unwrap_or("");
            let folder = f.get("folder").and_then(|v| v.as_str()).unwrap_or(default_folder);
            let explicit_ct = f.get("contentType").and_then(|v| v.as_str());
            let overwrite = f.get("overwrite").and_then(|v| v.as_bool()).unwrap_or(default_overwrite);

            match decode_base64_payload(raw_b64) {
                Ok((bytes, detected_ct)) => {
                    let ct = explicit_ct.or(detected_ct.as_deref());
                    let combined_base = combine_folder(token.base_prefix.as_deref(), folder);
                    let (target_folder, clean_fname) = split_folder_and_file(&combined_base, rel_path);
                    match state
                        .s3
                        .upload_bytes(&prof, &token.bucket, &target_folder, &clean_fname, bytes, ct, overwrite)
                        .await
                    {
                        Ok(mut res) => {
                            if let Some(obj) = res.as_object_mut() {
                                obj.remove("url");
                            }
                            uploaded.push(res);
                        }
                        Err(e) => errors.push(serde_json::json!({ "fileName": rel_path, "message": e })),
                    }
                }
                Err(e) => errors.push(serde_json::json!({ "fileName": rel_path, "message": e })),
            }
        }
    }

    (
        StatusCode::OK,
        Json(serde_json::json!({
            "success": errors.is_empty(),
            "bucket": token.bucket,
            "uploadedCount": uploaded.len(),
            "uploaded": uploaded,
            "errors": errors
        })),
    )
        .into_response()
}

async fn get_single_photo(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<PhotoQuery>,
) -> Response {
    let Some(token) = authenticate_with_query(
        &state,
        &headers,
        q.token.as_deref(),
        q.api_key.as_deref(),
    )
    .await
    else {
        return unauthorized().into_response();
    };
    if !token.allow_get {
        return forbidden("get").into_response();
    }

    if q.key.as_deref().unwrap_or("").trim().is_empty()
        && q.file_name.as_deref().unwrap_or("").trim().is_empty()
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "success": false, "error": "Parameter 'key' atau 'fileName' wajib diisi." })),
        )
            .into_response();
    }

    let prof = match find_profile(&state, &token.profile_id).await {
        Ok(p) => p,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "success": false, "error": e })),
            )
                .into_response();
        }
    };

    let resolved = match resolve_key(&token, q.key.as_deref(), &q.folder, q.file_name.as_deref()) {
        Ok(k) => k,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "success": false, "error": e })),
            )
                .into_response();
        }
    };

    match state.s3.download_object(&prof, &token.bucket, &resolved).await {
        Ok((fname, ct, lm, bytes)) => {
            let has_query_token = q.token.as_deref().map(|s| !s.trim().is_empty()).unwrap_or(false)
                || q.api_key.as_deref().map(|s| !s.trim().is_empty()).unwrap_or(false);
            let is_json_format = q.format.as_deref().map(|s| s.eq_ignore_ascii_case("json")).unwrap_or(false);
            let return_raw = q.raw.unwrap_or(false) || (has_query_token && !is_json_format);

            if return_raw {
                let content_type = if ct.trim().is_empty() {
                    "application/octet-stream".to_string()
                } else {
                    ct
                };
                return (
                    StatusCode::OK,
                    [
                        (header::CONTENT_TYPE, content_type),
                        (header::CACHE_CONTROL, "private, max-age=3600".to_string()),
                    ],
                    bytes,
                )
                    .into_response();
            }

            let mut resp = build_photo_json(&resolved, &fname, &ct, lm, &bytes);
            if let Some(obj) = resp.as_object_mut() {
                obj.insert("success".to_string(), serde_json::json!(true));
            }
            (StatusCode::OK, Json(resp)).into_response()
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "success": false, "error": e })),
        )
            .into_response(),
    }
}

async fn get_photos_post(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> impl IntoResponse {
    let Some(token) = authenticate(&state, &headers).await else {
        return unauthorized();
    };
    if !token.allow_get {
        return forbidden("get");
    }

    let prof = match find_profile(&state, &token.profile_id).await {
        Ok(p) => p,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "success": false, "error": e })),
            )
        }
    };

    let mut keys_to_fetch = Vec::new();
    if let Some(arr) = body.get("keys").and_then(|v| v.as_array()) {
        for v in arr {
            if let Some(s) = v.as_str().filter(|s| !s.trim().is_empty()) {
                match resolve_key(&token, Some(s), "", None) {
                    Ok(k) => keys_to_fetch.push(k),
                    Err(e) => return (StatusCode::BAD_REQUEST, Json(serde_json::json!({ "success": false, "error": e }))),
                }
            }
        }
    } else if let Some(arr) = body.get("files").and_then(|v| v.as_array()) {
        let def_folder = body.get("folder").and_then(|v| v.as_str()).unwrap_or("");
        for item in arr {
            let k = item.get("key").and_then(|v| v.as_str());
            let f = item.get("folder").and_then(|v| v.as_str()).unwrap_or(def_folder);
            let fn_ = item.get("fileName").and_then(|v| v.as_str());
            match resolve_key(&token, k, f, fn_) {
                Ok(resolved) => keys_to_fetch.push(resolved),
                Err(e) => return (StatusCode::BAD_REQUEST, Json(serde_json::json!({ "success": false, "error": e }))),
            }
        }
    } else {
        let k = body.get("key").and_then(|v| v.as_str());
        let f = body.get("folder").and_then(|v| v.as_str()).unwrap_or("");
        let fn_ = body.get("fileName").and_then(|v| v.as_str());
        if k.unwrap_or("").trim().is_empty() && fn_.unwrap_or("").trim().is_empty() {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "success": false, "error": "Kirim 'key', 'fileName', 'keys', atau 'files'." })),
            );
        }
        match resolve_key(&token, k, f, fn_) {
            Ok(resolved) => keys_to_fetch.push(resolved),
            Err(e) => return (StatusCode::BAD_REQUEST, Json(serde_json::json!({ "success": false, "error": e }))),
        }
    }

    let mut items = Vec::new();
    let mut errors = Vec::new();
    for k in keys_to_fetch {
        match state.s3.download_object(&prof, &token.bucket, &k).await {
            Ok((fname, ct, lm, bytes)) => {
                items.push(build_photo_json(&k, &fname, &ct, lm, &bytes));
            }
            Err(e) => errors.push(serde_json::json!({ "key": k, "message": e })),
        }
    }

    let mut resp = serde_json::json!({
        "success": errors.is_empty(),
        "count": items.len(),
        "items": items,
        "errors": errors
    });
    if items.len() == 1 && errors.is_empty() {
        if let (Some(dst), Some(src)) = (resp.as_object_mut(), items[0].as_object()) {
            for (k, v) in src {
                dst.insert(k.clone(), v.clone());
            }
        }
    }
    (StatusCode::OK, Json(resp))
}

async fn list_photos(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<ListQuery>,
) -> impl IntoResponse {
    let Some(token) = authenticate(&state, &headers).await else {
        return unauthorized();
    };
    if !token.allow_get {
        return forbidden("get");
    }

    let prof = match find_profile(&state, &token.profile_id).await {
        Ok(p) => p,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "success": false, "error": e })),
            )
        }
    };

    let target_folder = combine_folder(token.base_prefix.as_deref(), &q.folder);
    let limit = q
        .max_keys
        .unwrap_or(50)
        .clamp(1, if q.include_base64 { 30 } else { 200 });

    match state
        .s3
        .list_gallery_objects(
            &prof,
            &token.bucket,
            &target_folder,
            &q.month,
            "",
            q.include_subfolders.unwrap_or(true),
            "",
            limit,
        )
        .await
    {
        Ok(listed) => {
            let raw_items = listed
                .get("items")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let mut out_items = Vec::new();
            for mut it in raw_items {
                if q.include_base64 {
                    if let Some(k) = it.get("key").and_then(|v| v.as_str()) {
                        if let Ok((fname, ct, lm, bytes)) =
                            state.s3.download_object(&prof, &token.bucket, k).await
                        {
                            out_items.push(build_photo_json(k, &fname, &ct, lm, &bytes));
                        }
                    }
                } else {
                    if let Some(obj) = it.as_object_mut() {
                        obj.remove("url");
                    }
                    out_items.push(it);
                }
            }
            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "success": true,
                    "bucket": token.bucket,
                    "folder": target_folder,
                    "count": out_items.len(),
                    "items": out_items
                })),
            )
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "success": false, "error": e })),
        ),
    }
}

async fn delete_photos(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> impl IntoResponse {
    let Some(token) = authenticate(&state, &headers).await else {
        return unauthorized();
    };
    if !token.allow_delete {
        return forbidden("delete");
    }

    let prof = match find_profile(&state, &token.profile_id).await {
        Ok(p) => p,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "success": false, "error": e })),
            )
        }
    };

    let mut keys_to_delete = Vec::new();
    if let Some(arr) = body.get("keys").and_then(|v| v.as_array()) {
        for v in arr {
            if let Some(s) = v.as_str().filter(|s| !s.trim().is_empty()) {
                match resolve_key(&token, Some(s), "", None) {
                    Ok(k) => keys_to_delete.push(k),
                    Err(e) => return (StatusCode::BAD_REQUEST, Json(serde_json::json!({ "success": false, "error": e }))),
                }
            }
        }
    } else if let Some(arr) = body.get("files").and_then(|v| v.as_array()) {
        let def_folder = body.get("folder").and_then(|v| v.as_str()).unwrap_or("");
        for item in arr {
            let k = item.get("key").and_then(|v| v.as_str());
            let f = item.get("folder").and_then(|v| v.as_str()).unwrap_or(def_folder);
            let fn_ = item.get("fileName").and_then(|v| v.as_str());
            match resolve_key(&token, k, f, fn_) {
                Ok(resolved) => keys_to_delete.push(resolved),
                Err(e) => return (StatusCode::BAD_REQUEST, Json(serde_json::json!({ "success": false, "error": e }))),
            }
        }
    } else {
        let k = body.get("key").and_then(|v| v.as_str());
        let f = body.get("folder").and_then(|v| v.as_str()).unwrap_or("");
        let fn_ = body.get("fileName").and_then(|v| v.as_str());
        if k.unwrap_or("").trim().is_empty() && fn_.unwrap_or("").trim().is_empty() {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "success": false, "error": "Kirim 'key', 'fileName', 'keys', atau 'files'." })),
            );
        }
        match resolve_key(&token, k, f, fn_) {
            Ok(resolved) => keys_to_delete.push(resolved),
            Err(e) => return (StatusCode::BAD_REQUEST, Json(serde_json::json!({ "success": false, "error": e }))),
        }
    }

    match state
        .s3
        .delete_objects(&prof, &token.bucket, &keys_to_delete)
        .await
    {
        Ok(mut res) => {
            if let Some(obj) = res.as_object_mut() {
                obj.insert("success".to_string(), serde_json::json!(true));
                obj.insert("deletedKeys".to_string(), serde_json::json!(keys_to_delete));
            }
            (StatusCode::OK, Json(res))
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "success": false, "error": e })),
        ),
    }
}

async fn delete_single_photo(
    state: State<AppState>,
    headers: HeaderMap,
    Query(q): Query<PhotoQuery>,
) -> impl IntoResponse {
    let body = serde_json::json!({
        "key": q.key,
        "folder": q.folder,
        "fileName": q.file_name
    });
    delete_photos(state, headers, Json(body)).await
}

