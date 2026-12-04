use axum::{extract::State, http::StatusCode, response::IntoResponse, Json};
use base64::{engine::general_purpose::STANDARD as B64_STD, Engine};
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;
use sqlx::{Column, PgPool, Row};
use std::time::Duration;

use crate::features::AppState;

fn erp_basic_auth_header() -> String {
    let creds = "BLACKCOFFEE:$2b$10$CKHJ9IukXqv9SDKzjSMix.GUez5MsAqf0xu1O4nZ2ixSC9LWvylIi";
    format!("Basic {}", B64_STD.encode(creds.as_bytes()))
}

async fn connect_consolidation_pool(state: &AppState) -> Result<PgPool, String> {
    let base_url = state
        .config
        .consolidation_db_url
        .clone()
        .unwrap_or_else(|| "postgres://postgres:postgre!PowerData@202608@127.0.0.1:8832/data_konsol".into());

    PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(6))
        .connect(&base_url)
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
            .form(&[
                ("responseCode", "dk-data-langganan"),
                ("requestParam", "{}"),
                ("authParam", &auth_param.to_string()),
            ])
            .send()
            .await
        {
            Ok(r) => match r.json::<Value>().await {
                Ok(v) => (StatusCode::OK, Json(v)),
                Err(_) => (StatusCode::BAD_REQUEST, Json(json!({ "STATUS": "N", "RESULT": "GAGAL MENDAPATKAN DATA" }))),
            },
            Err(_) => (StatusCode::BAD_REQUEST, Json(json!({ "STATUS": "N", "RESULT": "GAGAL MENDAPATKAN DATA" }))),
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
                "SELECT COALESCE(nama_langganan,'') AS nama_langganan, COALESCE(alamat,'') AS alamat, COALESCE(kode_kelurahan_lgn,'') AS kode_kelurahan_lgn, COALESCE(wilayah_deskripsi_lgn,'') AS wilayah_deskripsi_lgn, COALESCE(alamat_gudang,'') AS alamat_gudang, COALESCE(kode_kelurahan,'') AS kode_kelurahan, COALESCE(wilayah_deskripsi,'') AS wilayah_deskripsi, COALESCE(contact_person,'') AS contact_person, COALESCE(telepon,'') AS telepon, COALESCE(hp,'') AS hp, COALESCE(hp2,'') AS hp2, COALESCE(email1,'') AS email1, COALESCE(email2,'') AS email2, COALESCE(tahun_berdiri::text,'') AS tahun_berdiri, COALESCE(npwp,'') AS npwp, COALESCE(alamat_npwp,'') AS alamat_npwp, COALESCE(nomor_ktp,'') AS nomor_ktp, COALESCE(nama_ktp,'') AS nama_ktp, COALESCE(alamat_ktp,'') AS alamat_ktp, COALESCE(latitude::text,'') AS latitude, COALESCE(longitude::text,'') AS longitude, COALESCE(altitude::text,'') AS altitude, COALESCE(id_langganan,'') AS id_langganan FROM sch_konsol.mhs_langganan ORDER BY nama_langganan LIMIT 2000 OFFSET {offset}"
            );
            match query_pg_json_list(&pool, &sql).await {
                Ok(list) => (StatusCode::OK, Json(json!({ "STATUS": "Y", "RESULT": list, "PART_REQ": part_req }))),
                Err(_) => (StatusCode::BAD_REQUEST, Json(json!({ "STATUS": "N", "RESULT": "GAGAL MENDAPATKAN DATA" }))),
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
                    let id_lgn = parsed["ID_LANGGANAN"].as_str().unwrap_or("");
                    if !id_lgn.is_empty() && call_erp_relasi_callback(&state.http, &rp, &auth_param, id_lgn).await {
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
                        return (StatusCode::OK, Json(json!({ "STATUS": "Y", "RESULT": "SUKSES MENGUBAH DATA DATA" })));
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
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let mut m = serde_json::Map::new();
        for (i, c) in r.columns().iter().enumerate() {
            let v: Option<String> = r.try_get(i).ok().flatten();
            m.insert(c.name().to_string(), v.map(Value::String).unwrap_or(Value::Null));
        }
        out.push(Value::Object(m));
    }
    Ok(out)
}
