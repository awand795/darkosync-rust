use base64::{engine::general_purpose::STANDARD as B64_STD, Engine};
use chrono::{DateTime, FixedOffset, Utc};
use futures_util::stream::StreamExt;
use hmac::{Hmac, Mac};
use quick_xml::events::Event;
use quick_xml::Reader;
use reqwest::{Client, Method, StatusCode};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use zip::write::SimpleFileOptions;
use zip::ZipWriter;

type HmacSha256 = Hmac<Sha256>;

#[derive(Clone, Debug, Serialize, Deserialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct S3Profile {
    pub id: String,
    pub name: String,
    pub access_key: String,
    pub secret_key: String,
    pub region: String,
    pub endpoint_url: Option<String>,
    #[sqlx(default)]
    pub has_secret: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct S3ApiToken {
    pub id: String,
    pub name: String,
    pub token: String,
    pub profile_id: String,
    pub bucket: String,
    pub base_prefix: Option<String>,
    pub allow_get: bool,
    pub allow_upload: bool,
    pub allow_delete: bool,
    #[serde(rename = "active")]
    #[sqlx(rename = "is_active")]
    pub is_active: bool,
}

#[derive(Clone)]
pub struct S3Service {
    http: Client,
    region_cache: Arc<RwLock<HashMap<String, String>>>,
}

impl S3Service {
    pub fn new() -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(60))
            .build()
            .expect("reqwest client");
        Self {
            http,
            region_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn jakarta_offset() -> FixedOffset {
        FixedOffset::east_opt(7 * 3600).unwrap()
    }

    fn effective_region(p: &S3Profile, region_override: Option<&str>) -> String {
        region_override
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| {
                if p.region.trim().is_empty() {
                    "ap-southeast-1"
                } else {
                    p.region.trim()
                }
            })
            .to_string()
    }

    /// Returns (scheme, host, base_path) for either global S3 or bucket-scoped requests.
    fn endpoint_parts(p: &S3Profile, bucket: Option<&str>, region: &str) -> (String, String, String) {
        if let Some(ep) = &p.endpoint_url {
            let trimmed = ep.trim().trim_end_matches('/');
            if !trimmed.is_empty() {
                let (scheme, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
                    ("https".to_string(), r)
                } else if let Some(r) = trimmed.strip_prefix("http://") {
                    ("http".to_string(), r)
                } else {
                    ("https".to_string(), trimmed)
                };
                let (host, prefix_path) = match rest.find('/') {
                    Some(idx) => (rest[..idx].to_string(), rest[idx..].to_string()),
                    None => (rest.to_string(), String::new()),
                };
                let base_path = match bucket {
                    Some(b) => format!("{prefix_path}/{b}"),
                    None => prefix_path,
                };
                return (scheme, host, base_path);
            }
        }

        match bucket {
            Some(b) => (
                "https".to_string(),
                format!("{b}.s3.{region}.amazonaws.com"),
                String::new(),
            ),
            None => (
                "https".to_string(),
                format!("s3.{region}.amazonaws.com"),
                String::new(),
            ),
        }
    }

    fn encode_uri_path(path: &str) -> String {
        path.split('/')
            .map(|seg| aws_uri_encode(seg))
            .collect::<Vec<_>>()
            .join("/")
    }

    fn build_canonical_query(query: &BTreeMap<String, String>) -> String {
        query
            .iter()
            .map(|(k, v)| format!("{}={}", aws_uri_encode(k), aws_uri_encode(v)))
            .collect::<Vec<_>>()
            .join("&")
    }

    async fn send_signed(
        &self,
        p: &S3Profile,
        method: Method,
        bucket: Option<&str>,
        key: Option<&str>,
        query: BTreeMap<String, String>,
        body: Vec<u8>,
        extra_headers: Vec<(&str, String)>,
        region_override: Option<&str>,
    ) -> Result<(StatusCode, HashMap<String, String>, Vec<u8>), String> {
        let region = Self::effective_region(p, region_override);
        let (scheme, host, base_path) = Self::endpoint_parts(p, bucket, &region);

        let raw_path = match key {
            Some(k) if !k.is_empty() => format!("{base_path}/{}", k.trim_start_matches('/')),
            _ => {
                if base_path.is_empty() {
                    "/".to_string()
                } else {
                    base_path.clone()
                }
            }
        };
        let canonical_uri = Self::encode_uri_path(&raw_path);
        let canonical_query = Self::build_canonical_query(&query);

        let url = if canonical_query.is_empty() {
            format!("{scheme}://{host}{canonical_uri}")
        } else {
            format!("{scheme}://{host}{canonical_uri}?{canonical_query}")
        };

        let now = Utc::now();
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.format("%Y%m%d").to_string();
        let payload_hash = sha256_hex(&body);

        let mut headers_to_sign: BTreeMap<String, String> = BTreeMap::new();
        headers_to_sign.insert("host".to_string(), host.clone());
        headers_to_sign.insert("x-amz-content-sha256".to_string(), payload_hash.clone());
        headers_to_sign.insert("x-amz-date".to_string(), amz_date.clone());
        for (hk, hv) in &extra_headers {
            headers_to_sign.insert(hk.to_ascii_lowercase(), hv.trim().to_string());
        }

        let canonical_headers: String = headers_to_sign
            .iter()
            .map(|(k, v)| format!("{k}:{v}\n"))
            .collect();
        let signed_headers: String = headers_to_sign
            .keys()
            .cloned()
            .collect::<Vec<_>>()
            .join(";");

        let canonical_request = format!(
            "{}\n{}\n{}\n{}\n{}\n{}",
            method.as_str(),
            canonical_uri,
            canonical_query,
            canonical_headers,
            signed_headers,
            payload_hash
        );

        let credential_scope = format!("{date_stamp}/{region}/s3/aws4_request");
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{}\n{}\n{}",
            amz_date,
            credential_scope,
            sha256_hex(canonical_request.as_bytes())
        );

        let signing_key = derive_signing_key(p.secret_key.trim(), &date_stamp, &region, "s3");
        let signature = hmac_hex(&signing_key, string_to_sign.as_bytes());
        let auth_header = format!(
            "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
            p.access_key.trim(),
            credential_scope,
            signed_headers,
            signature
        );

        let mut req = self.http.request(method, &url);
        req = req
            .header("x-amz-date", &amz_date)
            .header("x-amz-content-sha256", &payload_hash)
            .header("Authorization", auth_header);
        for (hk, hv) in extra_headers {
            req = req.header(hk, hv);
        }
        if !body.is_empty() {
            req = req.body(body);
        }

        let resp = req.send().await.map_err(|e| format!("{e}"))?;
        let status = resp.status();
        let mut resp_headers = HashMap::new();
        for (k, v) in resp.headers() {
            if let Ok(vs) = v.to_str() {
                resp_headers.insert(k.as_str().to_ascii_lowercase(), vs.to_string());
            }
        }
        let bytes = resp.bytes().await.map_err(|e| format!("{e}"))?.to_vec();
        Ok((status, resp_headers, bytes))
    }

    pub fn presign_get_url(
        &self,
        p: &S3Profile,
        bucket: &str,
        key: &str,
        region: &str,
        expires_secs: u64,
    ) -> String {
        let (scheme, host, base_path) = Self::endpoint_parts(p, Some(bucket), region);
        let raw_path = format!("{base_path}/{}", key.trim_start_matches('/'));
        let canonical_uri = Self::encode_uri_path(&raw_path);

        let now = Utc::now();
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.format("%Y%m%d").to_string();
        let credential_scope = format!("{date_stamp}/{region}/s3/aws4_request");

        let mut query = BTreeMap::new();
        query.insert(
            "X-Amz-Algorithm".to_string(),
            "AWS4-HMAC-SHA256".to_string(),
        );
        query.insert(
            "X-Amz-Credential".to_string(),
            format!("{}/{}", p.access_key.trim(), credential_scope),
        );
        query.insert("X-Amz-Date".to_string(), amz_date.clone());
        query.insert("X-Amz-Expires".to_string(), expires_secs.to_string());
        query.insert("X-Amz-SignedHeaders".to_string(), "host".to_string());

        let canonical_query = Self::build_canonical_query(&query);
        let canonical_request = format!(
            "GET\n{canonical_uri}\n{canonical_query}\nhost:{host}\n\nhost\nUNSIGNED-PAYLOAD"
        );
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
            sha256_hex(canonical_request.as_bytes())
        );
        let signing_key = derive_signing_key(p.secret_key.trim(), &date_stamp, region, "s3");
        let signature = hmac_hex(&signing_key, string_to_sign.as_bytes());

        format!("{scheme}://{host}{canonical_uri}?{canonical_query}&X-Amz-Signature={signature}")
    }

    pub async fn resolve_bucket_region(&self, p: &S3Profile, bucket: &str) -> String {
        if let Some(ep) = &p.endpoint_url {
            if !ep.trim().is_empty() {
                return Self::effective_region(p, None);
            }
        }

        let cache_key = format!("{}:{}", p.id, bucket);
        if let Some(cached) = self.region_cache.read().await.get(&cache_key) {
            return cached.clone();
        }

        let default_reg = Self::effective_region(p, None);
        let mut q = BTreeMap::new();
        q.insert("location".to_string(), String::new());

        match self
            .send_signed(
                p,
                Method::GET,
                Some(bucket),
                None,
                q,
                Vec::new(),
                Vec::new(),
                Some(&default_reg),
            )
            .await
        {
            Ok((status, _, bytes)) if status.is_success() => {
                let xml = String::from_utf8_lossy(&bytes);
                let loc = extract_single_tag(&xml, "LocationConstraint").unwrap_or_default();
                let resolved = if loc.trim().is_empty() {
                    "us-east-1".to_string()
                } else if loc.trim().eq_ignore_ascii_case("EU") {
                    "eu-west-1".to_string()
                } else {
                    loc.trim().to_string()
                };
                self.region_cache
                    .write()
                    .await
                    .insert(cache_key, resolved.clone());
                resolved
            }
            _ => default_reg,
        }
    }

    pub async fn list_buckets(&self, p: &S3Profile) -> Result<Vec<serde_json::Value>, String> {
        let (status, _, bytes) = self
            .send_signed(
                p,
                Method::GET,
                None,
                None,
                BTreeMap::new(),
                Vec::new(),
                Vec::new(),
                None,
            )
            .await?;

        let xml = String::from_utf8_lossy(&bytes);
        if !status.is_success() {
            return Err(extract_s3_error(&xml, status));
        }
        Ok(parse_list_buckets_xml(&xml))
    }

    pub async fn list_gallery_objects(
        &self,
        p: &S3Profile,
        bucket: &str,
        prefix: &str,
        month: &str,
        date: &str,
        include_subfolders: bool,
        continuation_token: &str,
        max_keys: usize,
    ) -> Result<serde_json::Value, String> {
        let bucket_region = self.resolve_bucket_region(p, bucket).await;
        let mut clean_prefix = prefix.trim().to_string();
        if !clean_prefix.is_empty() && !clean_prefix.ends_with('/') {
            clean_prefix.push('/');
        }
        let target_month = if month.trim().is_empty() { "ALL" } else { month.trim() };
        let target_date = if date.trim().is_empty() { "ALL" } else { date.trim() };
fn evaluate_gallery_object(
    key: &str,
    last_modified: Option<&str>,
    clean_prefix: &str,
    include_subfolders: bool,
    target_date: &str,
    target_month: &str,
    jakarta: &FixedOffset,
) -> Option<(Option<DateTime<Utc>>, String)> {
    if key.ends_with('/') || !is_supported_key(key) {
        return None;
    }
    if !include_subfolders {
        let rel = key.strip_prefix(clean_prefix).unwrap_or(key);
        if rel.contains('/') {
            return None;
        }
    }
    let lm_opt = last_modified
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&Utc));
    let lm_jkt = lm_opt.map(|dt| dt.with_timezone(jakarta));

    if !target_date.eq_ignore_ascii_case("ALL") {
        let dt = lm_jkt?;
        if dt.format("%Y-%m-%d").to_string() != target_date {
            return None;
        }
    } else if !target_month.eq_ignore_ascii_case("ALL") {
        let dt = lm_jkt?;
        if dt.format("%Y-%m").to_string() != target_month {
            return None;
        }
    }

    let date_key = lm_jkt
        .map(|dt| dt.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| "Unknown".to_string());
    Some((lm_opt, date_key))
}

        let page_limit = max_keys.clamp(50, 1000);

        let mut folders: Vec<serde_json::Value> = Vec::new();
        let mut items: Vec<serde_json::Value> = Vec::new();
        let mut next_token: Option<String>;
        let mut is_truncated: bool;

        if continuation_token.trim().is_empty() {
            let mut folder_entries: Vec<(String, String)> = Vec::new();
            let mut seen_prefixes = std::collections::HashSet::new();
            let mut folder_tok: Option<String> = None;
            let mut folder_pages = 0;

            loop {
                let mut q = BTreeMap::new();
                q.insert("list-type".to_string(), "2".to_string());
                q.insert("prefix".to_string(), clean_prefix.clone());
                q.insert("delimiter".to_string(), "/".to_string());
                q.insert("max-keys".to_string(), "1000".to_string());
                if let Some(tok) = &folder_tok {
                    q.insert("continuation-token".to_string(), tok.clone());
                }

                let (status, _, bytes) = self
                    .send_signed(
                        p,
                        Method::GET,
                        Some(bucket),
                        None,
                        q,
                        Vec::new(),
                        Vec::new(),
                        Some(&bucket_region),
                    )
                    .await?;
                let xml = String::from_utf8_lossy(&bytes);
                if !status.is_success() {
                    return Err(extract_s3_error(&xml, status));
                }
                let parsed = parse_list_v2_xml(&xml);
                for full_prefix in parsed.common_prefixes {
                    let mut folder_name = full_prefix
                        .strip_prefix(&clean_prefix)
                        .unwrap_or(&full_prefix)
                        .to_string();
                    if folder_name.ends_with('/') {
                        folder_name.pop();
                    }
                    if !folder_name.is_empty() && seen_prefixes.insert(full_prefix.clone()) {
                        folder_entries.push((folder_name, full_prefix));
                    }
                }
                folder_pages += 1;
                if !parsed.is_truncated
                    || parsed.next_continuation_token.is_none()
                    || folder_pages >= 20
                {
                    break;
                }
                folder_tok = parsed.next_continuation_token;
            }

            let sub_checks: Vec<(String, String, bool)> = futures_util::stream::iter(folder_entries)
                .map(|(fname, fprefix)| {
                    let reg = bucket_region.clone();
                    async move {
                        let mut sub_tok: Option<String> = None;
                        let mut sub_pages = 0;
                        let has_sub = loop {
                            let mut sq = BTreeMap::new();
                            sq.insert("list-type".to_string(), "2".to_string());
                            sq.insert("prefix".to_string(), fprefix.clone());
                            sq.insert("delimiter".to_string(), "/".to_string());
                            // Use 1000 instead of 1: S3 counts Contents (e.g. 0-byte folder markers or files)
                            // toward max-keys before CommonPrefixes, so max-keys=1 hides subfolders!
                            sq.insert("max-keys".to_string(), "1000".to_string());
                            if let Some(tok) = &sub_tok {
                                sq.insert("continuation-token".to_string(), tok.clone());
                            }
                            match self
                                .send_signed(p, Method::GET, Some(bucket), None, sq, Vec::new(), Vec::new(), Some(&reg))
                                .await
                            {
                                Ok((st, _, b)) if st.is_success() => {
                                    let sxml = String::from_utf8_lossy(&b);
                                    let sp = parse_list_v2_xml(&sxml);
                                    if !sp.common_prefixes.is_empty() {
                                        break true;
                                    }
                                    sub_pages += 1;
                                    if !sp.is_truncated || sp.next_continuation_token.is_none() || sub_pages >= 20 {
                                        break false;
                                    }
                                    sub_tok = sp.next_continuation_token;
                                }
                                _ => break true,
                            }
                        };
                        (fname, fprefix, has_sub)
                    }
                })
                .buffer_unordered(10)
                .collect()
                .await;

            let mut sorted_folders = sub_checks;
            sorted_folders.sort_by(|a, b| a.0.cmp(&b.0));
            for (folder_name, full_prefix, has_sub) in sorted_folders {
                folders.push(serde_json::json!({
                    "name": folder_name,
                    "prefix": full_prefix,
                    "hasSubfolders": has_sub
                }));
            }
        }

        let mut current_token = if continuation_token.trim().is_empty() {
            None
        } else {
            Some(continuation_token.trim().to_string())
        };
        let mut safety_loops = 0;
        let jakarta = Self::jakarta_offset();

        loop {
            let mut q = BTreeMap::new();
            q.insert("list-type".to_string(), "2".to_string());
            q.insert("prefix".to_string(), clean_prefix.clone());
            q.insert("max-keys".to_string(), "1000".to_string());
            if !include_subfolders {
                q.insert("delimiter".to_string(), "/".to_string());
            }
            if let Some(tok) = &current_token {
                q.insert("continuation-token".to_string(), tok.clone());
            }

            let (status, _, bytes) = self
                .send_signed(
                    p,
                    Method::GET,
                    Some(bucket),
                    None,
                    q,
                    Vec::new(),
                    Vec::new(),
                    Some(&bucket_region),
                )
                .await?;
            let xml = String::from_utf8_lossy(&bytes);
            if !status.is_success() {
                return Err(extract_s3_error(&xml, status));
            }
            let parsed = parse_list_v2_xml(&xml);

            for obj in parsed.contents {
                let Some((lm_opt, date_key)) = evaluate_gallery_object(
                    &obj.key,
                    obj.last_modified.as_deref(),
                    &clean_prefix,
                    include_subfolders,
                    target_date,
                    target_month,
                    &jakarta,
                ) else {
                    continue;
                };

                let url = self.presign_get_url(p, bucket, &obj.key, &bucket_region, 3600);
                let file_name = obj.key.rsplit('/').next().unwrap_or(&obj.key);

                items.push(serde_json::json!({
                    "key": obj.key,
                    "fileName": file_name,
                    "contentType": guess_content_type(&obj.key),
                    "fileType": classify_file_type(&obj.key),
                    "size": obj.size,
                    "lastModified": lm_opt.map(|d| d.to_rfc3339()),
                    "dateKey": date_key,
                    "url": url
                }));
            }

            is_truncated = parsed.is_truncated;
            current_token = parsed.next_continuation_token;
            next_token = if is_truncated {
                current_token.clone()
            } else {
                None
            };
            safety_loops += 1;
            if !is_truncated || items.len() >= page_limit || safety_loops >= 30 {
                break;
            }
        }

        let mut total_count: usize = items.len();
        let mut date_counts: BTreeMap<String, usize> = BTreeMap::new();
        for it in &items {
            if let Some(dk) = it.get("dateKey").and_then(|v| v.as_str()) {
                *date_counts.entry(dk.to_string()).or_insert(0) += 1;
            }
        }

        // On initial page load, if S3 still has more objects, scan remaining XML metadata (without presigning)
        // so the UI can display exact totalCount and per-date counts even when loading 1,000 items per batch.
        if continuation_token.trim().is_empty() && is_truncated {
            let mut count_tok = next_token.clone();
            let mut count_loops = 0;
            while let Some(tok) = count_tok.take() {
                let mut q = BTreeMap::new();
                q.insert("list-type".to_string(), "2".to_string());
                q.insert("prefix".to_string(), clean_prefix.clone());
                q.insert("max-keys".to_string(), "1000".to_string());
                if !include_subfolders {
                    q.insert("delimiter".to_string(), "/".to_string());
                }
                q.insert("continuation-token".to_string(), tok);

                let Ok((status, _, bytes)) = self
                    .send_signed(
                        p,
                        Method::GET,
                        Some(bucket),
                        None,
                        q,
                        Vec::new(),
                        Vec::new(),
                        Some(&bucket_region),
                    )
                    .await
                else {
                    break;
                };
                if !status.is_success() {
                    break;
                }
                let xml = String::from_utf8_lossy(&bytes);
                let parsed = parse_list_v2_xml(&xml);
                for obj in parsed.contents {
                    if let Some((_, date_key)) = evaluate_gallery_object(
                        &obj.key,
                        obj.last_modified.as_deref(),
                        &clean_prefix,
                        include_subfolders,
                        target_date,
                        target_month,
                        &jakarta,
                    ) {
                        total_count += 1;
                        *date_counts.entry(date_key).or_insert(0) += 1;
                    }
                }
                count_loops += 1;
                if parsed.is_truncated && count_loops < 100 {
                    count_tok = parsed.next_continuation_token;
                } else {
                    break;
                }
            }
        }

        items.sort_by(|a, b| {
            let la = a.get("lastModified").and_then(|v| v.as_str()).unwrap_or("");
            let lb = b.get("lastModified").and_then(|v| v.as_str()).unwrap_or("");
            lb.cmp(la)
        });

        Ok(serde_json::json!({
            "bucket": bucket,
            "prefix": clean_prefix,
            "month": target_month,
            "region": bucket_region,
            "folders": folders,
            "items": items,
            "totalCount": total_count,
            "dateCounts": date_counts,
            "isTruncated": is_truncated,
            "nextContinuationToken": next_token
        }))
    }

    pub async fn upload_bytes(
        &self,
        p: &S3Profile,
        bucket: &str,
        folder: &str,
        raw_file_name: &str,
        bytes: Vec<u8>,
        content_type: Option<&str>,
        overwrite: bool,
    ) -> Result<serde_json::Value, String> {
        if bytes.is_empty() {
            return Err("File kosong.".to_string());
        }
        let bucket_region = self.resolve_bucket_region(p, bucket).await;

        let clean_file_name = sanitize_file_name(raw_file_name);
        let clean_folder = normalize_folder_prefix(folder);
        let resolved_ct = content_type
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| guess_content_type(&clean_file_name).to_string());

        let target_key = if overwrite {
            format!("{clean_folder}{clean_file_name}")
        } else {
            self.resolve_unique_key(p, bucket, &bucket_region, &clean_folder, &clean_file_name)
                .await
        };

        let size = bytes.len();
        let (status, _, resp_bytes) = self
            .send_signed(
                p,
                Method::PUT,
                Some(bucket),
                Some(&target_key),
                BTreeMap::new(),
                bytes,
                vec![("content-type", resolved_ct.clone())],
                Some(&bucket_region),
            )
            .await?;

        if !status.is_success() {
            let xml = String::from_utf8_lossy(&resp_bytes);
            return Err(extract_s3_error(&xml, status));
        }

        let now = Utc::now();
        let date_key = now
            .with_timezone(&Self::jakarta_offset())
            .format("%Y-%m-%d")
            .to_string();
        let final_file_name = target_key.rsplit('/').next().unwrap_or(&target_key);
        let url = self.presign_get_url(p, bucket, &target_key, &bucket_region, 3600);

        Ok(serde_json::json!({
            "key": target_key,
            "fileName": final_file_name,
            "folder": clean_folder,
            "contentType": resolved_ct,
            "size": size,
            "lastModified": now.to_rfc3339(),
            "dateKey": date_key,
            "url": url
        }))
    }

    /// Uploads raw bytes directly to `target_key` (used by background SFTP->S3 folder sync).
    /// Returns `Ok(true)` if uploaded, `Ok(false)` if skipped because key already exists and `!overwrite`.
    pub async fn put_exact_object(
        &self,
        p: &S3Profile,
        bucket: &str,
        target_key: &str,
        bytes: Vec<u8>,
        overwrite: bool,
    ) -> Result<bool, String> {
        let clean_key = target_key.trim().trim_start_matches('/').to_string();
        if clean_key.is_empty() {
            return Err("Target key kosong.".to_string());
        }
        let bucket_region = self.resolve_bucket_region(p, bucket).await;
        if !overwrite && self.head_exists(p, bucket, &bucket_region, &clean_key).await {
            return Ok(false);
        }
        let resolved_ct = guess_content_type(&clean_key).to_string();
        let (status, _, resp_bytes) = self
            .send_signed(
                p,
                Method::PUT,
                Some(bucket),
                Some(&clean_key),
                BTreeMap::new(),
                bytes,
                vec![("content-type", resolved_ct)],
                Some(&bucket_region),
            )
            .await?;
        if !status.is_success() {
            let xml = String::from_utf8_lossy(&resp_bytes);
            return Err(extract_s3_error(&xml, status));
        }
        Ok(true)
    }

    pub async fn download_object(
        &self,
        p: &S3Profile,
        bucket: &str,
        key: &str,
    ) -> Result<(String, String, Option<String>, Vec<u8>), String> {
        let clean_key = key.trim().trim_start_matches('/').to_string();
        if clean_key.is_empty() {
            return Err("Key file wajib diisi.".to_string());
        }
        let bucket_region = self.resolve_bucket_region(p, bucket).await;

        let (status, headers, bytes) = self
            .send_signed(
                p,
                Method::GET,
                Some(bucket),
                Some(&clean_key),
                BTreeMap::new(),
                Vec::new(),
                Vec::new(),
                Some(&bucket_region),
            )
            .await?;

        if !status.is_success() {
            let xml = String::from_utf8_lossy(&bytes);
            return Err(extract_s3_error(&xml, status));
        }

        let file_name = clean_key.rsplit('/').next().unwrap_or(&clean_key).to_string();
        let ct = headers
            .get("content-type")
            .filter(|s| !s.is_empty())
            .cloned()
            .unwrap_or_else(|| guess_content_type(&file_name).to_string());
        let lm = headers.get("last-modified").cloned();

        Ok((file_name, ct, lm, bytes))
    }

    pub async fn build_zip(
        &self,
        p: &S3Profile,
        bucket: &str,
        keys: &[String],
    ) -> Result<Vec<u8>, String> {
        if keys.is_empty() {
            return Err("Daftar key kosong.".to_string());
        }
        let mut buf = Vec::new();
        {
            let mut zip = ZipWriter::new(std::io::Cursor::new(&mut buf));
            let options = SimpleFileOptions::default();
            let mut used = HashSet::new();

            for raw_key in keys {
                if raw_key.trim().is_empty() {
                    continue;
                }
                let (base_name, _, _, data) = self.download_object(p, bucket, raw_key).await?;
                let mut entry_name = base_name.clone();
                let mut counter = 1;
                while used.contains(&entry_name) {
                    if let Some(dot) = base_name.rfind('.') {
                        entry_name = format!(
                            "{}_{}{}",
                            &base_name[..dot],
                            counter,
                            &base_name[dot..]
                        );
                    } else {
                        entry_name = format!("{base_name}_{counter}");
                    }
                    counter += 1;
                }
                used.insert(entry_name.clone());
                zip.start_file(entry_name, options)
                    .map_err(|e| format!("{e}"))?;
                zip.write_all(&data).map_err(|e| format!("{e}"))?;
            }
            zip.finish().map_err(|e| format!("{e}"))?;
        }
        Ok(buf)
    }

    pub async fn delete_objects(
        &self,
        p: &S3Profile,
        bucket: &str,
        keys: &[String],
    ) -> Result<serde_json::Value, String> {
        if keys.is_empty() {
            return Ok(serde_json::json!({ "deletedCount": 0, "errors": [] }));
        }
        let bucket_region = self.resolve_bucket_region(p, bucket).await;

        let mut deleted_count = 0usize;
        let mut errors: Vec<serde_json::Value> = Vec::new();

        for chunk in keys.chunks(1000) {
            let mut xml_body = String::from("<Delete>");
            for k in chunk {
                xml_body.push_str("<Object><Key>");
                xml_body.push_str(&xml_escape(k));
                xml_body.push_str("</Key></Object>");
            }
            xml_body.push_str("</Delete>");
            let body_bytes = xml_body.into_bytes();

            let md5_digest = md5_base64(&body_bytes);
            let mut q = BTreeMap::new();
            q.insert("delete".to_string(), String::new());

            let (status, _, resp_bytes) = self
                .send_signed(
                    p,
                    Method::POST,
                    Some(bucket),
                    None,
                    q,
                    body_bytes,
                    vec![
                        ("content-type", "application/xml".to_string()),
                        ("content-md5", md5_digest),
                    ],
                    Some(&bucket_region),
                )
                .await?;

            let resp_xml = String::from_utf8_lossy(&resp_bytes);
            if !status.is_success() {
                return Err(extract_s3_error(&resp_xml, status));
            }
            let (del_cnt, errs) = parse_delete_result_xml(&resp_xml);
            deleted_count += del_cnt;
            errors.extend(errs);
        }

        Ok(serde_json::json!({
            "deletedCount": deleted_count,
            "errors": errors
        }))
    }

    async fn head_exists(&self, p: &S3Profile, bucket: &str, region: &str, key: &str) -> bool {
        match self
            .send_signed(
                p,
                Method::HEAD,
                Some(bucket),
                Some(key),
                BTreeMap::new(),
                Vec::new(),
                Vec::new(),
                Some(region),
            )
            .await
        {
            Ok((status, _, _)) => status.is_success(),
            Err(_) => false,
        }
    }

    async fn resolve_unique_key(
        &self,
        p: &S3Profile,
        bucket: &str,
        region: &str,
        folder: &str,
        file_name: &str,
    ) -> String {
        let candidate = format!("{folder}{file_name}");
        if !self.head_exists(p, bucket, region, &candidate).await {
            return candidate;
        }

        let suffix = Utc::now()
            .with_timezone(&Self::jakarta_offset())
            .format("%Y%m%d_%H%M%S")
            .to_string();

        let (stem, ext) = match file_name.rfind('.') {
            Some(dot) if dot > 0 => (&file_name[..dot], &file_name[dot..]),
            _ => (file_name, ""),
        };

        let mut next = format!("{folder}{stem}_{suffix}{ext}");
        let mut seq = 1;
        while self.head_exists(p, bucket, region, &next).await && seq < 50 {
            next = format!("{folder}{stem}_{suffix}_{seq}{ext}");
            seq += 1;
        }
        next
    }
}

fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

fn hmac_bytes(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC key");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn hmac_hex(key: &[u8], data: &[u8]) -> String {
    hex::encode(hmac_bytes(key, data))
}

fn derive_signing_key(secret: &str, date_stamp: &str, region: &str, service: &str) -> Vec<u8> {
    let k_date = hmac_bytes(format!("AWS4{secret}").as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_bytes(&k_date, region.as_bytes());
    let k_service = hmac_bytes(&k_region, service.as_bytes());
    hmac_bytes(&k_service, b"aws4_request")
}

fn aws_uri_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-' | b'~' | b'.' => {
                out.push(*b as char);
            }
            _ => {
                out.push_str(&format!("%{:02X}", b));
            }
        }
    }
    out
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

/// Computes Content-MD5 base64 without adding another crate dependency? Wait — S3 multi-delete requires Content-MD5!
/// Let's use a tiny pure-Rust RFC 1321 MD5 implementation (40 lines) so zero extra crates are needed!
fn md5_base64(data: &[u8]) -> String {
    let digest = md5_raw(data);
    B64_STD.encode(digest)
}

fn md5_raw(input: &[u8]) -> [u8; 16] {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
        0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
        0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
        0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
        0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
        0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
        0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
        0xeb86d391,
    ];
    let mut msg = input.to_vec();
    let bit_len = (input.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());

    let (mut a0, mut b0, mut c0, mut d0) = (0x67452301u32, 0xefcdab89u32, 0x98badcfeu32, 0x10325476u32);
    for chunk in msg.chunks_exact(64) {
        let mut m = [0u32; 16];
        for i in 0..16 {
            m[i] = u32::from_le_bytes([chunk[i * 4], chunk[i * 4 + 1], chunk[i * 4 + 2], chunk[i * 4 + 3]]);
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = match i {
                0..=15 => ((b & c) | ((!b) & d), i),
                16..=31 => ((d & b) | ((!d) & c), (5 * i + 1) % 16),
                32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | (!d)), (7 * i) % 16),
            };
            let temp = d;
            d = c;
            c = b;
            b = b.wrapping_add(a.wrapping_add(f).wrapping_add(K[i]).wrapping_add(m[g]).rotate_left(S[i]));
            a = temp;
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }
    let mut out = [0u8; 16];
    out[0..4].copy_from_slice(&a0.to_le_bytes());
    out[4..8].copy_from_slice(&b0.to_le_bytes());
    out[8..12].copy_from_slice(&c0.to_le_bytes());
    out[12..16].copy_from_slice(&d0.to_le_bytes());
    out
}

struct S3ObjectMeta {
    key: String,
    size: i64,
    last_modified: Option<String>,
}

struct ListV2Parsed {
    common_prefixes: Vec<String>,
    contents: Vec<S3ObjectMeta>,
    is_truncated: bool,
    next_continuation_token: Option<String>,
}

fn extract_single_tag(xml: &str, tag: &str) -> Option<String> {
    let mut reader = Reader::from_str(xml);
    let mut in_tag = false;
    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) if e.local_name().as_ref() == tag.as_bytes() => in_tag = true,
            Ok(Event::Text(t)) if in_tag => return t.unescape().ok().map(|s| s.to_string()),
            Ok(Event::End(e)) if e.local_name().as_ref() == tag.as_bytes() => return Some(String::new()),
            Ok(Event::Eof) | Err(_) => return None,
            _ => {}
        }
    }
}

fn extract_s3_error(xml: &str, status: StatusCode) -> String {
    let code = extract_single_tag(xml, "Code").unwrap_or_default();
    let msg = extract_single_tag(xml, "Message").unwrap_or_default();
    if !code.is_empty() || !msg.is_empty() {
        format!("S3 HTTP {}: {} - {}", status.as_u16(), code, msg)
    } else {
        format!("S3 HTTP {}", status.as_u16())
    }
}

fn parse_list_buckets_xml(xml: &str) -> Vec<serde_json::Value> {
    let mut reader = Reader::from_str(xml);
    let mut out = Vec::new();
    let mut in_bucket = false;
    let mut cur_tag = String::new();
    let mut name = String::new();
    let mut cdate = None::<String>;

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let t = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                if t == "Bucket" {
                    in_bucket = true;
                    name.clear();
                    cdate = None;
                } else if in_bucket {
                    cur_tag = t;
                }
            }
            Ok(Event::Text(t)) if in_bucket => {
                if let Ok(val) = t.unescape() {
                    if cur_tag == "Name" {
                        name.push_str(&val);
                    } else if cur_tag == "CreationDate" {
                        cdate = Some(val.to_string());
                    }
                }
            }
            Ok(Event::End(e)) => {
                let t = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                if t == "Bucket" && in_bucket {
                    out.push(serde_json::json!({
                        "name": name,
                        "creationDate": cdate
                    }));
                    in_bucket = false;
                }
                cur_tag.clear();
            }
            Ok(Event::Eof) | Err(_) => break,
            _ => {}
        }
    }
    out
}

fn parse_list_v2_xml(xml: &str) -> ListV2Parsed {
    let mut reader = Reader::from_str(xml);
    let mut parsed = ListV2Parsed {
        common_prefixes: Vec::new(),
        contents: Vec::new(),
        is_truncated: false,
        next_continuation_token: None,
    };
    let mut in_contents = false;
    let mut in_cp = false;
    let mut cur_tag = String::new();
    let mut cur_key = String::new();
    let mut cur_size: i64 = 0;
    let mut cur_lm: Option<String> = None;
    let mut cur_prefix = String::new();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let t = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                match t.as_str() {
                    "Contents" => {
                        in_contents = true;
                        cur_key.clear();
                        cur_size = 0;
                        cur_lm = None;
                    }
                    "CommonPrefixes" => {
                        in_cp = true;
                        cur_prefix.clear();
                    }
                    _ => cur_tag = t,
                }
            }
            Ok(Event::Text(t)) => {
                if let Ok(val) = t.unescape() {
                    if in_contents {
                        match cur_tag.as_str() {
                            "Key" => cur_key.push_str(&val),
                            "Size" => cur_size = val.trim().parse().unwrap_or(0),
                            "LastModified" => cur_lm = Some(val.trim().to_string()),
                            _ => {}
                        }
                    } else if in_cp && cur_tag == "Prefix" {
                        cur_prefix.push_str(&val);
                    } else if cur_tag == "IsTruncated" {
                        parsed.is_truncated = val.trim().eq_ignore_ascii_case("true");
                    } else if cur_tag == "NextContinuationToken" {
                        parsed.next_continuation_token = Some(val.to_string());
                    }
                }
            }
            Ok(Event::End(e)) => {
                let t = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                if t == "Contents" && in_contents {
                    parsed.contents.push(S3ObjectMeta {
                        key: cur_key.clone(),
                        size: cur_size,
                        last_modified: cur_lm.take(),
                    });
                    in_contents = false;
                } else if t == "CommonPrefixes" && in_cp {
                    if !cur_prefix.is_empty() {
                        parsed.common_prefixes.push(cur_prefix.clone());
                    }
                    in_cp = false;
                }
                cur_tag.clear();
            }
            Ok(Event::Eof) | Err(_) => break,
            _ => {}
        }
    }
    parsed
}

fn parse_delete_result_xml(xml: &str) -> (usize, Vec<serde_json::Value>) {
    let mut reader = Reader::from_str(xml);
    let mut deleted = 0usize;
    let mut errors = Vec::new();
    let mut in_error = false;
    let mut cur_tag = String::new();
    let mut err_key = String::new();
    let mut err_msg = String::new();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let t = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                if t == "Deleted" {
                    deleted += 1;
                } else if t == "Error" {
                    in_error = true;
                    err_key.clear();
                    err_msg.clear();
                } else if in_error {
                    cur_tag = t;
                }
            }
            Ok(Event::Text(t)) if in_error => {
                if let Ok(val) = t.unescape() {
                    if cur_tag == "Key" {
                        err_key.push_str(&val);
                    } else if cur_tag == "Message" {
                        err_msg.push_str(&val);
                    }
                }
            }
            Ok(Event::End(e)) => {
                let t = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                if t == "Error" && in_error {
                    errors.push(serde_json::json!({
                        "key": err_key,
                        "message": if err_msg.is_empty() { "Unknown error" } else { &err_msg }
                    }));
                    in_error = false;
                }
                cur_tag.clear();
            }
            Ok(Event::Eof) | Err(_) => break,
            _ => {}
        }
    }
    (deleted, errors)
}

pub fn normalize_folder_prefix(folder: &str) -> String {
    let cleaned = folder
        .trim()
        .replace('\\', "/")
        .trim_matches('/')
        .to_string();
    if cleaned.is_empty() || cleaned.contains("..") {
        String::new()
    } else {
        format!("{cleaned}/")
    }
}

pub fn sanitize_file_name(raw: &str) -> String {
    let name = raw
        .trim()
        .replace('\\', "/")
        .rsplit('/')
        .next()
        .unwrap_or("")
        .replace(['\r', '\n'], "")
        .replace("..", "");
    if name.is_empty() {
        let ts = Utc::now().format("%Y%m%d_%H%M%S");
        format!("image_{ts}.png")
    } else {
        name
    }
}

pub fn split_folder_and_file(base_folder: &str, raw_path_or_name: &str) -> (String, String) {
    let norm = raw_path_or_name
        .trim()
        .replace('\\', "/")
        .trim_start_matches('/')
        .to_string();
    let (sub_dir, fname) = match norm.rfind('/') {
        Some(idx) => (&norm[..idx], &norm[idx + 1..]),
        None => ("", norm.as_str()),
    };
    let clean_sub: String = sub_dir
        .split('/')
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "." && !s.contains(".."))
        .collect::<Vec<_>>()
        .join("/");
    let base_norm = normalize_folder_prefix(base_folder);
    let combined_folder = if clean_sub.is_empty() {
        base_norm
    } else {
        format!("{base_norm}{clean_sub}/")
    };
    (combined_folder, sanitize_file_name(fname))
}

pub fn guess_content_type(file_name: &str) -> &'static str {
    let ext = file_name
        .rsplit('.')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    match ext.as_str() {
        "jpg" | "jpeg" | "jfif" => "image/jpeg",
        "png" => "image/png",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "bmp" => "image/bmp",
        "svg" => "image/svg+xml",
        "avif" => "image/avif",
        "heic" => "image/heic",
        "pdf" => "application/pdf",
        "xls" => "application/vnd.ms-excel",
        "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "csv" => "text/csv",
        "doc" => "application/msword",
        "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        _ => "application/octet-stream",
    }
}

pub fn classify_file_type(key: &str) -> &'static str {
    let ext = key.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    match ext.as_str() {
        "pdf" => "pdf",
        "xls" | "xlsx" | "csv" => "excel",
        "doc" | "docx" => "word",
        _ => "image",
    }
}

pub fn is_supported_key(key: &str) -> bool {
    let ext = match key.rsplit('.').next() {
        Some(e) if e.len() < key.len() => e.to_ascii_lowercase(),
        _ => return false,
    };
    matches!(
        ext.as_str(),
        "jpg"
            | "jpeg"
            | "png"
            | "gif"
            | "webp"
            | "bmp"
            | "svg"
            | "avif"
            | "heic"
            | "jfif"
            | "pdf"
            | "xls"
            | "xlsx"
            | "csv"
            | "doc"
            | "docx"
    )
}
