use axum::{extract::{Multipart, Path, Query, State}, http::StatusCode, response::IntoResponse, Json};
use chrono::NaiveDateTime;
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::{Column, Row};
use uuid::Uuid;
use crate::features::compare::routes::parse_spreadsheet_or_csv;
use crate::features::AppState;

// â”€â”€ File Upload (sch_excel) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

#[derive(Deserialize)]
pub(super) struct PreviewPageQuery {
    #[serde(default = "def_page1")]
    page: usize,
    #[serde(default = "def_ps50", rename = "pageSize")]
    page_size: usize,
}
fn def_page1() -> usize {
    1
}
fn def_ps50() -> usize {
    50
}

fn clean_pg_ident(raw: &str) -> String {
    let mut s: String = raw
        .trim()
        .to_ascii_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    while s.contains("__") {
        s = s.replace("__", "_");
    }
    let s = s.trim_matches('_').to_string();
    if s.is_empty() {
        format!("tbl_{}", &Uuid::new_v4().to_string()[..8])
    } else if s.chars().next().map(|c| c.is_ascii_digit()).unwrap_or(false) {
        format!("t_{s}")
    } else {
        s
    }
}

pub(super) async fn file_upload_csv_excel(
    State(state): State<AppState>,
    mut multipart: Multipart,
) -> impl IntoResponse {
    let mut bytes_opt: Option<Vec<u8>> = None;
    let mut orig_name = String::new();
    let mut custom_table = String::new();
    let mut description = String::new();

    while let Ok(Some(field)) = multipart.next_field().await {
        let name = field.name().unwrap_or("").to_string();
        if name == "file" {
            orig_name = field.file_name().unwrap_or("data.csv").to_string();
            if let Ok(b) = field.bytes().await {
                bytes_opt = Some(b.to_vec());
            }
        } else if name == "tableName" {
            if let Ok(t) = field.text().await {
                custom_table = t.trim().to_string();
            }
        } else if name == "description" {
            if let Ok(t) = field.text().await {
                description = t.trim().to_string();
            }
        }
    }

    let Some(bytes) = bytes_opt else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "File wajib diupload" })));
    };
    if description.is_empty() {
        let ts = chrono::Utc::now().format("%Y-%m-%d %H:%M:%S");
        description = format!("Uploaded from {orig_name} on {ts}");
    }
    let lower = orig_name.to_ascii_lowercase();
    let ftype = if lower.ends_with(".csv") { "csv" } else { "excel" };

    let (cols, rows) = match parse_spreadsheet_or_csv(&orig_name, &bytes) {
        Ok(v) => v,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    };

    let tname = if custom_table.is_empty() {
        let stem = orig_name.rsplit('.').nth(1).unwrap_or(&orig_name);
        clean_pg_ident(stem)
    } else {
        clean_pg_ident(&custom_table)
    };
    if tname == "_file_uploads" {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "Nama tabel tidak diizinkan" })));
    }

    let col_defs: Vec<String> = cols.iter().map(|c| format!("\"{}\" TEXT", c.replace('"', ""))).collect();
    let drop_sql = format!("DROP TABLE IF EXISTS sch_excel.\"{tname}\"");
    let create_sql = format!("CREATE TABLE sch_excel.\"{tname}\" ({})", col_defs.join(", "));
    let _ = sqlx::query(&drop_sql).execute(&state.pg).await;
    if let Err(e) = sqlx::query(&create_sql).execute(&state.pg).await {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": e.to_string() })));
    }

    let col_list: Vec<String> = cols.iter().map(|c| format!("\"{}\"", c.replace('"', ""))).collect();
    for chunk in rows.chunks(200) {
        let vals: Vec<String> = chunk
            .iter()
            .map(|r| {
                let cells: Vec<String> = (0..cols.len())
                    .map(|i| {
                        let s = r.get(i).map(String::as_str).unwrap_or("");
                        format!("'{}'", s.replace('\'', "''"))
                    })
                    .collect();
                format!("({})", cells.join(", "))
            })
            .collect();
        let ins_sql = format!(
            "INSERT INTO sch_excel.\"{tname}\" ({}) VALUES {}",
            col_list.join(", "),
            vals.join(", ")
        );
        if let Err(e) = sqlx::query(&ins_sql).execute(&state.pg).await {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": e.to_string() })));
        }
    }

    let row_cnt = rows.len() as i32;
    let _ = sqlx::query(
        r#"
        INSERT INTO sch_excel._file_uploads (table_name, original_filename, file_type, description, row_count)
        VALUES ($1,$2,$3,$4,$5)
        ON CONFLICT (table_name) DO UPDATE SET
            original_filename = EXCLUDED.original_filename,
            file_type = EXCLUDED.file_type,
            description = EXCLUDED.description,
            row_count = EXCLUDED.row_count,
            created_at = CURRENT_TIMESTAMP
        "#,
    )
    .bind(&tname)
    .bind(&orig_name)
    .bind(ftype)
    .bind(&description)
    .bind(row_cnt)
    .execute(&state.pg)
    .await;

    (
        StatusCode::OK,
        Json(json!({
            "success": true,
            "tableName": tname,
            "originalFilename": orig_name,
            "fileType": ftype,
            "description": description,
            "rowCount": row_cnt,
            "columnsCount": cols.len()
        })),
    )
}

pub(super) async fn list_uploaded_tables(State(state): State<AppState>) -> impl IntoResponse {
    match sqlx::query(
        "SELECT table_name, original_filename, file_type, description, row_count, created_at FROM sch_excel._file_uploads ORDER BY created_at DESC",
    )
    .fetch_all(&state.pg)
    .await
    {
        Ok(rows) => {
            let list: Vec<Value> = rows
                .into_iter()
                .map(|r| {
                    json!({
                        "table_name": r.try_get::<String, _>("table_name").unwrap_or_default(),
                        "original_filename": r.try_get::<Option<String>, _>("original_filename").ok().flatten(),
                        "file_type": r.try_get::<Option<String>, _>("file_type").ok().flatten(),
                        "description": r.try_get::<Option<String>, _>("description").ok().flatten(),
                        "row_count": r.try_get::<i32, _>("row_count").unwrap_or(0),
                        "created_at": r.try_get::<Option<NaiveDateTime>, _>("created_at").ok().flatten().map(|d| d.to_string())
                    })
                })
                .collect();
            (StatusCode::OK, Json(json!(list)))
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn preview_uploaded_table(
    State(state): State<AppState>,
    Path(table_name): Path<String>,
    Query(q): Query<PreviewPageQuery>,
) -> impl IntoResponse {
    let clean = clean_pg_ident(&table_name);
    let page = q.page.max(1);
    let page_size = q.page_size.clamp(1, 500);
    let offset = ((page - 1) * page_size) as i64;

    let total_rows: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM sch_excel.\"{clean}\""))
        .fetch_one(&state.pg)
        .await
        .unwrap_or(0);

    let cols: Vec<String> = sqlx::query_scalar(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = 'sch_excel' AND table_name = $1 ORDER BY ordinal_position",
    )
    .bind(&clean)
    .fetch_all(&state.pg)
    .await
    .unwrap_or_default();

    let rows_res = sqlx::query(&format!(
        "SELECT * FROM sch_excel.\"{clean}\" LIMIT {} OFFSET {}",
        page_size, offset
    ))
    .fetch_all(&state.pg)
    .await;

    match rows_res {
        Ok(rows) => {
            let mut out_rows = Vec::new();
            for r in rows {
                let mut m = serde_json::Map::new();
                for c in r.columns() {
                    let v: Option<String> = r.try_get(c.name()).ok().flatten();
                    m.insert(c.name().to_string(), v.map(Value::String).unwrap_or(Value::Null));
                }
                out_rows.push(Value::Object(m));
            }
            let total_pages = ((total_rows as usize) + page_size - 1) / page_size;
            (
                StatusCode::OK,
                Json(json!({
                    "tableName": clean,
                    "columns": cols,
                    "rows": out_rows,
                    "totalRows": total_rows,
                    "page": page,
                    "pageSize": page_size,
                    "totalPages": if total_rows == 0 { 0 } else { total_pages }
                })),
            )
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn delete_uploaded_table(
    State(state): State<AppState>,
    Path(table_name): Path<String>,
) -> impl IntoResponse {
    if table_name.eq_ignore_ascii_case("_file_uploads") {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "Cannot delete metadata table" })));
    }
    let clean = clean_pg_ident(&table_name);
    let _ = sqlx::query(&format!("DROP TABLE IF EXISTS sch_excel.\"{clean}\""))
        .execute(&state.pg)
        .await;
    let _ = sqlx::query("DELETE FROM sch_excel._file_uploads WHERE table_name = $1")
        .bind(&clean)
        .execute(&state.pg)
        .await;
    (
        StatusCode::OK,
        Json(json!({
            "success": true,
            "message": format!("Tabel {clean} berhasil dihapus dari schema sch_excel")
        })),
    )
}

pub(super) async fn update_uploaded_table(
    State(state): State<AppState>,
    Path(table_name): Path<String>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let old_clean = clean_pg_ident(&table_name);
    let new_raw = body
        .get("newTableName")
        .or_else(|| body.get("tableName"))
        .and_then(|v| v.as_str())
        .unwrap_or(&old_clean);
    let new_clean = clean_pg_ident(new_raw);
    if table_name.trim().eq_ignore_ascii_case("_file_uploads")
        || new_raw.trim().eq_ignore_ascii_case("_file_uploads")
        || old_clean == "_file_uploads"
        || new_clean == "_file_uploads"
    {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "Cannot rename system table _file_uploads" })));
    }
    let desc = body.get("description").and_then(|v| v.as_str()).unwrap_or("");

    if new_clean != old_clean {
        if let Err(e) = sqlx::query(&format!(
            "ALTER TABLE sch_excel.\"{old_clean}\" RENAME TO \"{new_clean}\""
        ))
        .execute(&state.pg)
        .await
        {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": e.to_string() })));
        }
    }

    let _ = sqlx::query(
        "UPDATE sch_excel._file_uploads SET table_name = $2, description = $3 WHERE table_name = $1",
    )
    .bind(&old_clean)
    .bind(&new_clean)
    .bind(desc)
    .execute(&state.pg)
    .await;

    (
        StatusCode::OK,
        Json(json!({
            "success": true,
            "tableName": new_clean,
            "description": desc
        })),
    )
}

