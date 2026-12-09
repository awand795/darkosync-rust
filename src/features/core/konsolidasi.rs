use axum::{extract::State, http::StatusCode, response::IntoResponse, Json};
use base64::{engine::general_purpose::STANDARD as B64_STD, Engine};
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use std::time::Duration;

use crate::features::AppState;

fn erp_basic_auth_header() -> String {
    let creds = "BLACKCOFFEE:$2b$10$CKHJ9IukXqv9SDKzjSMix.GUez5MsAqf0xu1O4nZ2ixSC9LWvylIi";
    format!("Basic {}", B64_STD.encode(creds.as_bytes()))
}

async fn connect_consolidation_pool(state: &AppState) -> Result<PgPool, String> {
    let mut url = state.config.consolidation_db_url.clone();
    let mut user = state.config.consolidation_db_user.clone();
    let mut pass = state.config.consolidation_db_password.clone();

    if url.as_deref().map(str::trim).unwrap_or("").is_empty() {
        if let Ok(prop) = std::env::var("PROPERTY_SPRING_BOOT") {
            if let Ok(v) = serde_json::from_str::<Value>(&prop) {
                if let Some(cfg) = v.get("CONFIGURE_DB_CONSOLIDATION") {
                    if let Some(u) = cfg.get("URL").and_then(|x| x.as_str()).filter(|s| !s.trim().is_empty()) {
                        url = Some(u.to_string());
                    }
                    if let Some(usr) = cfg.get("USER").and_then(|x| x.as_str()).filter(|s| !s.trim().is_empty()) {
                        user = Some(usr.to_string());
                    }
                    if let Some(pw) = cfg.get("PASSWORD").and_then(|x| x.as_str()).filter(|s| !s.trim().is_empty()) {
                        pass = Some(pw.to_string());
                    }
                }
            }
        }
    }

    let raw_url = url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("postgres://127.0.0.1:8832/data_konsol");
    let clean_url = raw_url.strip_prefix("jdbc:").unwrap_or(raw_url);
    let clean_url = if let Some(rest) = clean_url.strip_prefix("postgresql://") {
        format!("postgres://{rest}")
    } else {
        clean_url.to_string()
    };

    let without_scheme = clean_url.strip_prefix("postgres://").unwrap_or(&clean_url);
    let (auth_part, host_db_part) = match without_scheme.rsplit_once('@') {
        Some((a, h)) => (Some(a), h),
        None => (None, without_scheme),
    };
    let (host_port, db_with_q) = host_db_part.split_once('/').unwrap_or((host_db_part, "data_konsol"));
    let db_name = db_with_q.split('?').next().unwrap_or("data_konsol");
    let (host, port_str) = host_port.rsplit_once(':').unwrap_or((host_port, "5432"));
    let port: u16 = port_str.parse().unwrap_or(8832);

    let mut eff_user = user.unwrap_or_else(|| "postgres".into());
    let mut eff_pass = pass.unwrap_or_else(|| "postgre!PowerData@202608".into());
    if let Some(a) = auth_part {
        if let Some((u, p)) = a.split_once(':') {
            if !u.is_empty() { eff_user = u.to_string(); }
            if !p.is_empty() { eff_pass = p.to_string(); }
        }
    }

    let opts = PgConnectOptions::new()
        .host(host)
        .port(port)
        .database(db_name)
        .username(&eff_user)
        .password(&eff_pass);

    PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(6))
        .connect_with(opts)
        .await
        .map_err(|e| format!("{e}"))
}

async fn call_erp_relasi_callback(
    http: &reqwest::Client,
    req_param: &Value,
    auth_param: &Value,
    id_langganan: &str,
) -> bool {
    let kode_langganan = req_param["kode_langganan"].as_str().unwrap_or("").trim();
    if id_langganan.is_empty() || kode_langganan.is_empty() {
        return false;
    }
    let url_erp = req_param["url_erp"].as_str().unwrap_or("");
    let endpoint = match req_param["api_method"].as_str().unwrap_or("standart-api").to_ascii_lowercase().as_str() {
        "standart-api" => "postdata",
        "custom-api" => "postquery",
        _ => "",
    };
    let target_url = format!("{url_erp}erp-ws-main/ws/{endpoint}");
    let req_payload = json!({
        "KODE_RELASI": id_langganan,
        "PROSES_KONSOL": "N",
        "KODE_LANGGANAN": kode_langganan,
    });
    let resp = http
        .post(&target_url)
        .header("Authorization", erp_basic_auth_header())
        .form(&[
            ("responseCode", "SET-MS-LANGGANAN-RELASI"),
            ("requestParam", &req_payload.to_string()),
            ("authParam", &auth_param.to_string()),
        ])
        .send()
        .await;
    if let Ok(r) = resp {
        if let Ok(v) = r.json::<Value>().await {
            return v["STATUS"].as_str().unwrap_or("").eq_ignore_ascii_case("Y");
        }
    }
    false
}

pub(super) async fn konsolidasi_dispatch(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let res_code = body["responseCode"].as_str().unwrap_or("").trim().to_string();
    let req_param: Value = match body.get("requestParam") {
        Some(Value::String(s)) => serde_json::from_str(s).unwrap_or(json!({})),
        Some(v) => v.clone(),
        None => json!({}),
    };
    let auth_param: Value = match body.get("authParam") {
        Some(Value::String(s)) => serde_json::from_str(s).unwrap_or(json!({})),
        Some(v) => v.clone(),
        None => json!({}),
    };

    if res_code == "GET-DATA-LANGGANAN-ERP" {
        let url_erp = req_param["url_erp"].as_str().unwrap_or("").trim_end_matches('/');
        if url_erp.is_empty() {
            return (StatusCode::BAD_REQUEST, Json(json!({ "STATUS": "N", "RESULT": "GAGAL MENDAPATKAN DATA" })));
        }
        let target_url = format!("{url_erp}/erp-ws-main/ws/postquery");
        return match state
            .http
            .post(&target_url)
            .header("Authorization", erp_basic_auth_header())
            .form(&[
                ("responseCode", "dk-data-langganan"),
                ("requestParam", "{}"),
                ("authParam", &auth_param.to_string()),
            ])
            .send()
            .await
        {
            Ok(r) => match r.json::<Value>().await {
                Ok(Value::Array(arr)) => (StatusCode::OK, Json(json!({ "STATUS": "Y", "RESULT": arr }))),
                Ok(v) if v.get("STATUS").is_some() => (StatusCode::OK, Json(v)),
                Ok(v) => (StatusCode::OK, Json(json!({ "STATUS": "Y", "RESULT": v }))),
                Err(e) => {
                    tracing::warn!("GET-DATA-LANGGANAN-ERP invalid JSON from {target_url}: {e}");
                    (StatusCode::BAD_REQUEST, Json(json!({ "STATUS": "N", "RESULT": "GAGAL MENDAPATKAN DATA" })))
                }
            },
            Err(e) => {
                tracing::warn!("GET-DATA-LANGGANAN-ERP request error to {target_url}: {e}");
                (StatusCode::BAD_REQUEST, Json(json!({ "STATUS": "N", "RESULT": "GAGAL MENDAPATKAN DATA" })))
            }
        };
    }

    let Ok(pool) = connect_consolidation_pool(&state).await else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "STATUS": "N", "RESULT": "GAGAL MENDAPATKAN DATA" })));
    };

    match res_code.as_str() {
        "GET-DATA-PERUSAHAAN" => {
            let pass = req_param["pass"].as_str().unwrap_or("").trim();
            let sql = if !pass.is_empty() && !pass.eq_ignore_ascii_case("ALL") {
                format!(
                    "SELECT COALESCE(kode_perusahaan,'') AS kode_perusahaan, COALESCE(nama_perusahaan,'') AS nama_perusahaan, COALESCE(nama_singkat,'') AS nama_singkat, COALESCE(url_erp,'') AS url_erp, COALESCE(akses,'') AS akses FROM sch_konsol.mhs_perusahaan WHERE status_tampil = 'Y' AND tipe_datasource = 'P' AND akses = '{}' ORDER BY nama_singkat, kode_perusahaan",
                    pass.replace('\'', "''")
                )
            } else {
                "SELECT COALESCE(kode_perusahaan,'') AS kode_perusahaan, COALESCE(nama_perusahaan,'') AS nama_perusahaan, COALESCE(nama_singkat,'') AS nama_singkat, COALESCE(url_erp,'') AS url_erp, COALESCE(akses,'') AS akses FROM sch_konsol.mhs_perusahaan WHERE status_tampil = 'Y' AND tipe_datasource = 'P' ORDER BY nama_singkat, kode_perusahaan".to_string()
            };
            match query_pg_json_list(&pool, &sql).await {
                Ok(list) => (StatusCode::OK, Json(json!({ "STATUS": "Y", "RESULT": list }))),
                Err(_) => (StatusCode::BAD_REQUEST, Json(json!({ "STATUS": "N", "RESULT": "GAGAL MENDAPATKAN DATA" }))),
            }
        }
        "GET-DATA-LANGGANAN-KONSOLIDASI" => {
            let page = req_param["page"].as_i64().unwrap_or(1).max(1);
            let offset = (page - 1) * 2000;
            let total: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM sch_konsol.mhs_langganan").fetch_one(&pool).await.unwrap_or(0);
            let part_req = (total + 1999) / 2000;
            let sql = format!(
                "SELECT COALESCE(nama_langganan,'') AS nama_langganan, COALESCE(alamat,'') AS alamat, COALESCE(kode_kelurahan_lgn,'') AS kode_kelurahan_lgn, COALESCE(wilayah_deskripsi_lgn,'') AS wilayah_deskripsi_lgn, COALESCE(alamat_gudang,'') AS alamat_gudang, COALESCE(kode_kelurahan,'') AS kode_kelurahan, COALESCE(wilayah_deskripsi,'') AS wilayah_deskripsi, COALESCE(contact_person,'') AS contact_person, COALESCE(telepon,'') AS telepon, COALESCE(hp,'') AS hp, COALESCE(hp2,'') AS hp2, COALESCE(email1,'') AS email1, COALESCE(email2,'') AS email2, COALESCE(tahun_berdiri::text,'') AS tahun_berdiri, COALESCE(npwp,'') AS npwp, COALESCE(alamat_npwp,'') AS alamat_npwp, COALESCE(nomor_ktp,'') AS nomor_ktp, COALESCE(nama_ktp,'') AS nama_ktp, COALESCE(alamat_ktp,'') AS alamat_ktp, COALESCE(latitude::text,'') AS latitude, COALESCE(longitude::text,'') AS longitude, COALESCE(altitude::text,'') AS altitude, COALESCE(id_langganan::text,'') AS id_langganan FROM sch_konsol.mhs_langganan ORDER BY nama_langganan LIMIT 2000 OFFSET {offset}"
            );
            match query_pg_json_list(&pool, &sql).await {
                Ok(list) => (StatusCode::OK, Json(json!({ "STATUS": "Y", "RESULT": list, "PART_REQ": part_req }))),
                Err(e) => {
                    tracing::warn!("GET-DATA-LANGGANAN-KONSOLIDASI query error: {e}");
                    (StatusCode::BAD_REQUEST, Json(json!({ "STATUS": "N", "RESULT": "GAGAL MENDAPATKAN DATA" })))
                }
            }
        }
        "GET-DATA-LANGGANAN-PERUSAHAAN" => {
            let kp = req_param["kode_perusahaan"].as_str().unwrap_or("").replace('\'', "''");
            let sql = format!("SELECT * FROM sch_konsol.view_langganan_perusahaan WHERE kode_perusahaan = '{kp}' ORDER BY nama_langganan, kode_perusahaan");
            match query_pg_json_list(&pool, &sql).await {
                Ok(list) => (StatusCode::OK, Json(json!({ "STATUS": "Y", "RESULT": list }))),
                Err(_) => (StatusCode::BAD_REQUEST, Json(json!({ "STATUS": "N", "RESULT": "GAGAL MENDAPATKAN DATA" }))),
            }
        }
        "SET-DATA-LANGGANAN-KONSOLIDASI" => {
            let mut rp = req_param.clone();
            rp["api_method"] = json!("standart-api");
            match sqlx::query_scalar::<_, String>("SELECT sch_konsol.insert_data_langganan($1)")
                .bind(rp.to_string())
                .fetch_one(&pool)
                .await
            {
                Ok(out_str) => {
                    let parsed: Value = serde_json::from_str(&out_str).unwrap_or(json!({}));
                    let id_lgn = match parsed.get("ID_LANGGANAN") {
                        Some(Value::String(s)) => s.clone(),
                        Some(Value::Number(n)) => n.to_string(),
                        _ => String::new(),
                    };
                    if !id_lgn.is_empty() && call_erp_relasi_callback(&state.http, &rp, &auth_param, &id_lgn).await {
                        return (StatusCode::OK, Json(json!({ "STATUS": "Y", "RESULT": "SUKSES MENYIMPAN DATA" })));
                    }
                    (StatusCode::BAD_REQUEST, Json(json!({ "STATUS": "N", "RESULT": "GAGAL MENGUBAH DATA" })))
                }
                Err(_) => (StatusCode::BAD_REQUEST, Json(json!({ "STATUS": "N", "RESULT": "GAGAL MENGUBAH DATA" }))),
            }
        }
        "UPT-DATA-LANGGANAN-KONSOLIDASI" => {
            let mut rp = req_param.clone();
            rp["api_method"] = json!("standart-api");
            let id_lgn = rp["id_langganan"].as_str().unwrap_or("").to_string();
            match sqlx::query_scalar::<_, String>("SELECT sch_konsol.match_data_langganan($1)")
                .bind(rp.to_string())
                .fetch_one(&pool)
                .await
            {
                Ok(out_str) => {
                    let parsed: Value = serde_json::from_str(&out_str).unwrap_or(json!({}));
                    if parsed["STATUS"].as_str().unwrap_or("").eq_ignore_ascii_case("Y") && !id_lgn.is_empty() {
                        if !rp["kode_langganan"].as_str().unwrap_or("").is_empty() {
                            if !call_erp_relasi_callback(&state.http, &rp, &auth_param, &id_lgn).await {
                                return (StatusCode::BAD_REQUEST, Json(json!({ "STATUS": "N", "RESULT": "GAGAL MENGUBAH DATA" })));
                            }
                        }
                        return (StatusCode::OK, Json(json!({ "STATUS": "Y", "RESULT": "SUKSES MENGUBAH DATA" })));
                    }
                    (StatusCode::BAD_REQUEST, Json(json!({ "STATUS": "N", "RESULT": "GAGAL MENGUBAH DATA" })))
                }
                Err(_) => (StatusCode::BAD_REQUEST, Json(json!({ "STATUS": "N", "RESULT": "GAGAL MENGUBAH DATA" }))),
            }
        }
        "UPT-DATA-LANGGANAN-KOREKSI" => {
            match sqlx::query_scalar::<_, String>("SELECT sch_konsol.update_data_langganan($1)")
                .bind(req_param.to_string())
                .fetch_one(&pool)
                .await
            {
                Ok(out_str) => {
                    let parsed: Value = serde_json::from_str(&out_str).unwrap_or(json!({}));
                    if parsed["STATUS"].as_str().unwrap_or("").eq_ignore_ascii_case("Y") {
                        return (StatusCode::OK, Json(json!({ "STATUS": "Y", "RESULT": "SUKSES MENGUBAH DATA" })));
                    }
                    (StatusCode::BAD_REQUEST, Json(json!({ "STATUS": "N", "RESULT": "GAGAL MENGUBAH DATA" })))
                }
                Err(_) => (StatusCode::BAD_REQUEST, Json(json!({ "STATUS": "N", "RESULT": "GAGAL MENGUBAH DATA" }))),
            }
        }
        other => (StatusCode::NOT_FOUND, Json(json!({ "STATUS": "N", "RESULT": format!("UNKNOWN RESPONSE CODE: {other}") }))),
    }
}

async fn query_pg_json_list(pool: &PgPool, sql: &str) -> Result<Vec<Value>, String> {
    let rows = sqlx::query(sql).fetch_all(pool).await.map_err(|e| format!("{e}"))?;
    let (_cols, decoded) = crate::infra::db_drivers::decode_pg_rows(&rows);
    Ok(decoded.into_iter().map(Value::Object).collect())
}
