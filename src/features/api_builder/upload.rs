use axum::{extract::Multipart, http::{HeaderMap, StatusCode}, Json};
use base64::{engine::general_purpose::STANDARD as B64_STD, Engine};
use image::ImageFormat;
use regex::Regex;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io::Cursor;
use std::net::Ipv4Addr;

use super::models::ApiEndpointDto;
use crate::features::s3_gallery::admin::find_profile;
use crate::features::AppState;
use crate::infra::s3_service::{normalize_folder_prefix, S3ApiToken};

pub fn is_blocked_executable_magic(bytes: &[u8]) -> bool {
    if bytes.len() >= 2 && bytes[0] == b'M' && bytes[1] == b'Z' {
        return true; // PE / DOS EXE / DLL
    }
    if bytes.len() >= 4 && &bytes[..4] == b"\x7fELF" {
        return true; // Linux ELF binary
    }
    if bytes.len() >= 2 && &bytes[..2] == b"#!" {
        return true; // Shell script
    }
    if bytes.len() >= 4
        && (bytes[..4] == [0xFE, 0xED, 0xFA, 0xCE]
            || bytes[..4] == [0xFE, 0xED, 0xFA, 0xCF]
            || bytes[..4] == [0xCF, 0xFA, 0xED, 0xFE])
    {
        return true; // Mach-O
    }
    false
}

pub fn check_allowed_extension(file_name: &str, allowed_csv: &str) -> bool {
    let clean = allowed_csv.trim();
    if clean.is_empty() || clean == "*" {
        return true;
    }
    let ext = file_name
        .rsplit('.')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if ext.is_empty() {
        return true;
    }
    clean
        .split(|c: char| c == ',' || c == ';' || c.is_whitespace())
        .map(|s| s.trim().trim_start_matches('.').to_ascii_lowercase())
        .any(|a| a == "*" || a == ext)
}

pub async fn extract_multipart_into_params(
    mut mp: Multipart,
    ep: &ApiEndpointDto,
    params: &mut HashMap<String, Value>,
) -> Result<(), (StatusCode, Json<Value>)> {
    let fparam = if ep.file_param_name.trim().is_empty() {
        "foto"
    } else {
        ep.file_param_name.trim()
    };
    let max_bytes = (ep.max_file_size_mb.max(1) as usize) * 1024 * 1024;

    while let Ok(Some(field)) = mp.next_field().await {
        let name = field.name().unwrap_or("").to_string();
        if name.is_empty() {
            continue;
        }
        let file_name = field.file_name().map(str::to_string);
        let content_type = field.content_type().map(str::to_string);

        if let Some(fname) = file_name {
            let bytes = field.bytes().await.map_err(|e| {
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "success": false, "error": "Bad Request", "message": format!("Gagal membaca file upload: {e}") })),
                )
            })?;
            if bytes.is_empty() {
                continue;
            }
            if is_blocked_executable_magic(&bytes) {
                return Err((
                    StatusCode::FORBIDDEN,
                    Json(json!({ "success": false, "error": "Forbidden", "message": format!("File '{}' terdeteksi sebagai executable berbahaya dan diblokir.", fname) })),
                ));
            }
            if !check_allowed_extension(&fname, &ep.allowed_extensions) {
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "success": false, "error": "Bad Request", "message": format!("Ekstensi file '{}' tidak diizinkan (allowed: {}).", fname, ep.allowed_extensions) })),
                ));
            }
            if bytes.len() > max_bytes {
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "success": false, "error": "Bad Request", "message": format!("Ukuran file melebihi batas maksimal {} MB.", ep.max_file_size_mb) })),
                ));
            }

            let mut final_bytes = bytes.to_vec();
            let mut mime = content_type.unwrap_or_else(|| "application/octet-stream".into());
            if ep.auto_compress_image && mime.starts_with("image/") {
                if let Ok(img) = image::load_from_memory(&bytes) {
                    let resized = img.thumbnail(
                        ep.image_max_width.max(100) as u32,
                        ep.image_max_height.max(100) as u32,
                    );
                    let mut out = Cursor::new(Vec::new());
                    if resized.write_to(&mut out, ImageFormat::Jpeg).is_ok() {
                        let cbytes = out.into_inner();
                        if !cbytes.is_empty() && cbytes.len() < final_bytes.len() {
                            final_bytes = cbytes;
                            mime = "image/jpeg".to_string();
                        }
                    }
                }
            }

            let b64 = B64_STD.encode(&final_bytes);
            let data_uri = format!("data:{mime};base64,{b64}");
            for target_k in [&name, fparam] {
                params.insert(target_k.to_string(), Value::String(data_uri.clone()));
                params.insert(format!("{target_k}_base64"), Value::String(b64.clone()));
                params.insert(format!("{target_k}_base64_data"), Value::String(data_uri.clone()));
                params.insert(format!("{target_k}_name"), Value::String(fname.clone()));
                params.insert(format!("{target_k}_filename"), Value::String(fname.clone()));
                params.insert(format!("{target_k}_mime"), Value::String(mime.clone()));
                params.insert(format!("{target_k}_content_type"), Value::String(mime.clone()));
                params.insert(format!("{target_k}_size"), json!(final_bytes.len()));
                params.insert(format!("{target_k}_original_size"), json!(bytes.len()));
            }
        } else if let Ok(txt) = field.text().await {
            params.insert(name, Value::String(txt));
        }
    }

    Ok(())
}

pub async fn process_file_upload_and_s3(
    state: &AppState,
    ep: &ApiEndpointDto,
    params: &mut HashMap<String, Value>,
) -> Result<Option<Value>, String> {
    let fparam = if ep.file_param_name.trim().is_empty() {
        "foto"
    } else {
        ep.file_param_name.trim()
    };

    let mut found_key: Option<String> = None;
    let mut raw_str = String::new();
    for k in [fparam, "file", "foto", "image"] {
        if let Some(Value::String(s)) = params.get(k) {
            let trimmed = s.trim();
            if !trimmed.is_empty()
                && !trimmed.starts_with("http://")
                && !trimmed.starts_with("https://")
            {
                found_key = Some(k.to_string());
                raw_str = trimmed.to_string();
                break;
            }
        }
    }

    let Some(source_key) = found_key else {
        return Ok(None);
    };

    let mut mime = params
        .get(&format!("{fparam}_mime"))
        .and_then(|v| v.as_str())
        .unwrap_or("image/jpeg")
        .to_string();
    let mut b64 = raw_str.as_str();
    if let Some(comma) = raw_str.find(',') {
        if raw_str.starts_with("data:") {
            let hdr = &raw_str[5..comma];
            if let Some(semi) = hdr.find(';') {
                mime = hdr[..semi].trim().to_string();
            }
            b64 = &raw_str[comma + 1..];
        }
    }
    let clean_b64: String = b64.chars().filter(|c| !c.is_whitespace()).collect();
    let decoded = B64_STD
        .decode(&clean_b64)
        .map_err(|_| "Data base64 tidak valid.".to_string())?;
    if decoded.is_empty() {
        return Ok(None);
    }
    if is_blocked_executable_magic(&decoded) {
        return Err("File terdeteksi sebagai executable berbahaya dan diblokir.".to_string());
    }

    let max_bytes = (ep.max_file_size_mb.max(1) as usize) * 1024 * 1024;
    if decoded.len() > max_bytes {
        return Err(format!(
            "Ukuran file melebihi batas maksimal {} MB.",
            ep.max_file_size_mb
        ));
    }

    let mut final_bytes = decoded.clone();
    let mut compressed = false;
    if ep.auto_compress_image && mime.starts_with("image/") {
        if let Ok(img) = image::load_from_memory(&decoded) {
            let resized = img.thumbnail(
                ep.image_max_width.max(100) as u32,
                ep.image_max_height.max(100) as u32,
            );
            let mut out = Cursor::new(Vec::new());
            if resized.write_to(&mut out, ImageFormat::Jpeg).is_ok() {
                let cbytes = out.into_inner();
                if !cbytes.is_empty() && cbytes.len() < final_bytes.len() {
                    final_bytes = cbytes;
                    mime = "image/jpeg".to_string();
                    compressed = true;
                }
            }
        }
    }

    let final_b64 = B64_STD.encode(&final_bytes);
    let data_uri = format!("data:{mime};base64,{final_b64}");

    params.insert(format!("{fparam}_base64"), Value::String(final_b64));
    params.insert(format!("{fparam}_base64_data"), Value::String(data_uri.clone()));
    params.insert(format!("{fparam}_mime"), Value::String(mime.clone()));
    params.insert(format!("{fparam}_size"), json!(final_bytes.len()));
    params.insert(format!("{fparam}_original_size"), json!(decoded.len()));

    if ep.file_storage_target.eq_ignore_ascii_case("S3") {
        let tid = ep
            .s3_token_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "Endpoint diset ke storage S3, tetapi S3 Token belum dipilih.".to_string())?;

        let tok = sqlx::query_as::<_, S3ApiToken>(
            "SELECT id, name, token, profile_id, bucket, base_prefix, allow_get, allow_upload, allow_delete, is_active FROM s3_api_tokens WHERE id = $1",
        )
        .bind(tid)
        .fetch_optional(&state.pg)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "S3 Token tidak ditemukan.".to_string())?;

        if !tok.is_active || !tok.allow_upload {
            return Err("S3 Token tidak aktif atau tidak memiliki izin upload.".to_string());
        }

        let prof = find_profile(state, &tok.profile_id).await?;
        let base = normalize_folder_prefix(tok.base_prefix.as_deref().unwrap_or(""));
        let sub_tpl = ep.s3_folder.as_deref().unwrap_or("");
        let sub = normalize_folder_prefix(&render_s3_template(sub_tpl, params));
        let target_folder = format!("{base}{sub}");

        let ext = if mime.contains("png") {
            "png"
        } else if mime.contains("webp") {
            "webp"
        } else {
            "jpg"
        };
        let fname_tpl = ep.s3_file_name_template.as_deref().unwrap_or("").trim();
        let existing_name = params
            .get(&format!("{fparam}_name"))
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .map(str::to_string);
        let mut raw_fname = if !fname_tpl.is_empty() {
            render_s3_template(fname_tpl, params)
        } else if let Some(en) = existing_name {
            en
        } else {
            format!("upload_{}.{ext}", chrono::Utc::now().timestamp_millis())
        };
        if !raw_fname.contains('.') {
            raw_fname.push('.');
            raw_fname.push_str(ext);
        }

        let uploaded = state
            .s3
            .upload_bytes(&prof, &tok.bucket, &target_folder, &raw_fname, final_bytes.clone(), Some(&mime), false)
            .await?;

        let s3_key = uploaded["key"].as_str().unwrap_or("").to_string();
        let s3_folder = uploaded["folder"].as_str().unwrap_or("").to_string();
        let s3_fname = uploaded["fileName"].as_str().unwrap_or("").to_string();
        let s3_url = format!(
            "/api/s3/v1/photo?folder={}&fileName={}&token={}",
            urlencoding::encode(&s3_folder),
            urlencoding::encode(&s3_fname),
            urlencoding::encode(&tok.token)
        );

        params.insert(fparam.to_string(), Value::String(s3_key.clone()));
        params.insert(source_key, Value::String(s3_key.clone()));
        params.insert(format!("{fparam}_s3_key"), Value::String(s3_key.clone()));
        params.insert(format!("{fparam}_s3_folder"), Value::String(s3_folder.clone()));
        params.insert(format!("{fparam}_file_name"), Value::String(s3_fname.clone()));
        params.insert(format!("{fparam}_name"), Value::String(s3_fname.clone()));
        params.insert(format!("{fparam}_s3_url"), Value::String(s3_url));

        return Ok(Some(json!({
            "storage": "S3",
            "field": fparam,
            "s3_bucket": tok.bucket,
            "s3_key": s3_key,
            "s3_folder": s3_folder,
            "s3_file_name": s3_fname,
            "size": final_bytes.len(),
            "original_size": decoded.len(),
            "mime_type": mime,
            "compressed": compressed
        })));
    }

    params.insert(fparam.to_string(), Value::String(data_uri));
    params.entry(format!("{fparam}_name")).or_insert_with(|| Value::String("upload.jpg".into()));
    Ok(Some(json!({
        "storage": "DATABASE",
        "field": fparam,
        "size": final_bytes.len(),
        "original_size": decoded.len(),
        "mime_type": mime,
        "compressed": compressed
    })))
}

fn render_s3_template(tpl: &str, params: &HashMap<String, Value>) -> String {
    let re = Regex::new(r"\{\{\s*([a-zA-Z0-9_.\-]+)\s*\}\}").unwrap();
    re.replace_all(tpl, |caps: &regex::Captures| {
        let key = caps.get(1).map(|m| m.as_str()).unwrap_or("");
        match key {
            "timestamp" => chrono::Utc::now().timestamp_millis().to_string(),
            "uuid" => uuid::Uuid::new_v4().to_string(),
            _ => params
                .get(key)
                .map(|v| crate::infra::db_drivers::json_scalar_to_string(v))
                .unwrap_or_default(),
        }
    })
    .to_string()
}

pub fn extract_client_ip(headers: &HeaderMap) -> String {
    for h in [
        "x-real-ip",
        "cf-connecting-ip",
        "x-forwarded-for",
        "proxy-client-ip",
        "wl-proxy-client-ip",
        "x-client-ip",
    ] {
        if let Some(val) = headers.get(h).and_then(|v| v.to_str().ok()) {
            let last = val.split(',').next_back().map(str::trim).unwrap_or("");
            if !last.is_empty() && !last.eq_ignore_ascii_case("unknown") {
                return normalize_ip(last);
            }
        }
    }
    "127.0.0.1".to_string()
}

fn normalize_ip(ip: &str) -> String {
    let s = ip.trim();
    if s == "::1" || s == "0:0:0:0:0:0:0:1" {
        return "127.0.0.1".to_string();
    }
    s.strip_prefix("::ffff:").unwrap_or(s).to_string()
}

pub fn is_ip_allowed(client_ip: &str, allowlist: &str) -> bool {
    let trimmed = allowlist.trim();
    if trimmed.is_empty() || trimmed == "*" || trimmed == "0.0.0.0/0" {
        return true;
    }
    let norm_client = normalize_ip(client_ip);
    for rule in trimmed.split(|c: char| c == ',' || c == ';' || c == '\n' || c == '\r') {
        let r = rule.trim();
        if r.is_empty() {
            continue;
        }
        if r == "*" || r == "0.0.0.0/0" || r == norm_client {
            return true;
        }
        if (r == "127.0.0.1" || r == "localhost") && (norm_client == "127.0.0.1" || norm_client == "::1") {
            return true;
        }
        if let Some(prefix) = r.strip_suffix('*') {
            if norm_client.starts_with(prefix) {
                return true;
            }
        }
        if let Some((net_s, bits_s)) = r.split_once('/') {
            if let (Ok(net_ip), Ok(cl_ip), Ok(bits)) = (
                net_s.parse::<Ipv4Addr>(),
                norm_client.parse::<Ipv4Addr>(),
                bits_s.parse::<u32>(),
            ) {
                let mask = if bits == 0 { 0u32 } else { (!0u32) << (32 - bits.min(32)) };
                if (u32::from(net_ip) & mask) == (u32::from(cl_ip) & mask) {
                    return true;
                }
            }
        }
    }
    false
}
