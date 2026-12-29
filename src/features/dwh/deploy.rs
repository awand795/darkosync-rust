use axum::{
    extract::State,
    response::sse::{Event, KeepAlive, Sse},
    Json,
};
use chrono::Utc;
use futures_util::stream::Stream;
use regex::Regex;
use serde_json::{json, Value};
use sqlx::Row;
use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::features::AppState;
use crate::infra::db_drivers;
use crate::infra::ssh_tunnel::SshTunnelConfig;

pub fn send_sse(tx: &mpsc::Sender<Result<Event, Infallible>>, line: impl Into<String>) {
    let msg: String = line.into();
    let _ = tx.try_send(Ok(Event::default().data(msg)));
}

pub async fn resolve_conn_val(state: &AppState, v: &Value) -> Result<db_drivers::TargetConnSpec, String> {
    if let Some(id) = v["id"].as_str().filter(|s| !s.trim().is_empty()) {
        if let Ok(stored) = db_drivers::load_conn_spec_by_id(&state.pg, id).await {
            return Ok(stored);
        }
    }
    db_drivers::resolve_conn_from_json(&state.pg, v).await
}

pub async fn wait_debezium_ready(state: &AppState, tx: &mpsc::Sender<Result<Event, Infallible>>) -> bool {
    let url = format!("{}/connectors", state.config.debezium_base_url.trim_end_matches('/'));
    for i in 0..60 {
        if let Ok(r) = state.http.get(&url).send().await {
            if r.status().is_success() {
                if i > 0 {
                    send_sse(tx, format!("Debezium is ready (attempt {}).", i + 1));
                }
                return true;
            }
        }
        if i == 0 {
            send_sse(tx, "Waiting for Debezium Kafka Connect to become ready (up to 120s)...");
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
    false
}

pub async fn register_connector(state: &AppState, name: &str, config: &Value) -> Result<(), String> {
    let base = state.config.debezium_base_url.trim_end_matches('/');
    let post_url = format!("{base}/connectors");
    let put_url = format!("{base}/connectors/{name}/config");
    let post_body = json!({ "name": name, "config": config });

    for attempt in 1..=3 {
        let resp = state.http.post(&post_url).json(&post_body).send().await;
        match resp {
            Ok(r) if r.status().is_success() => return Ok(()),
            Ok(r) if r.status().as_u16() == 409 => {
                let put_resp = state.http.put(&put_url).json(config).send().await.map_err(|e| format!("{e}"))?;
                if put_resp.status().is_success() {
                    return Ok(());
                }
                let code = put_resp.status().as_u16();
                let body = put_resp.text().await.unwrap_or_default();
                if attempt < 3 && (code == 409 || code >= 500) {
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    continue;
                }
                return Err(format!("Debezium PUT {name} HTTP {code}: {body}"));
            }
            Ok(r) => {
                let code = r.status().as_u16();
                let body = r.text().await.unwrap_or_default();
                if attempt < 3 && code >= 500 {
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    continue;
                }
                return Err(format!("Debezium POST {name} HTTP {code}: {body}"));
            }
            Err(e) => {
                if attempt < 3 {
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    continue;
                }
                return Err(format!("Debezium POST {name} error: {e}"));
            }
        }
    }
    Ok(())
}

pub fn clean_ident(raw: &str) -> String {
    raw.chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' })
        .collect()
}

pub async fn load_source_base_name(pg: &sqlx::PgPool, spec: &db_drivers::TargetConnSpec) -> String {
    let conn_name: Option<String> = sqlx::query_scalar("SELECT name FROM connections WHERE id = $1")
        .bind(&spec.id)
        .fetch_optional(pg)
        .await
        .ok()
        .flatten();
    let raw = conn_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| if spec.database.trim().is_empty() { &spec.id } else { &spec.database });
    raw.to_ascii_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' })
        .collect()
}

pub fn normalize_sql_for_match(sql: &str) -> String {
    let no_block = Regex::new(r"(?s)/\*.*?\*/").unwrap().replace_all(sql, " ");
    let no_line = Regex::new(r"--[^\n]*").unwrap().replace_all(&no_block, " ");
    no_line
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .trim_end_matches(';')
        .trim()
        .to_ascii_lowercase()
}

pub fn extract_cte_names(query: &str) -> HashSet<String> {
    let mut ctes = HashSet::new();
    let re = Regex::new(r"(?i)(?:WITH|,)\s+([a-zA-Z_][a-zA-Z0-9_]*)\s+AS\s*\(").unwrap();
    for cap in re.captures_iter(query) {
        if let Some(m) = cap.get(1) {
            ctes.insert(m.as_str().to_ascii_lowercase());
        }
    }
    ctes
}

pub fn extract_query_tables(query: &str) -> HashSet<String> {
    let ctes = extract_cte_names(query);
    // Strip EXTRACT(... FROM expr), TRIM(... FROM expr), and SUBSTRING(... FROM expr)
    // so column references after FROM inside those scalar functions are not mistaken for tables.
    let fn_from_re = Regex::new(r"(?is)\b(?:extract|trim|substring)\s*\([^)]*\)").unwrap();
    let scrubbed = fn_from_re.replace_all(query, "");
    let re = Regex::new(r"(?i)\b(?:from|join)\s+([a-zA-Z0-9_.\x22]+)").unwrap();
    let mut set = HashSet::new();
    for cap in re.captures_iter(&scrubbed) {
        if let Some(m) = cap.get(1) {
            let cleaned = m.as_str().replace('"', "");
            if cleaned.starts_with('(') || ctes.contains(&cleaned.to_ascii_lowercase()) {
                continue;
            }
            set.insert(if cleaned.contains('.') { cleaned } else { format!("public.{cleaned}") });
        }
    }
    set
}

pub fn map_type_to_clickhouse(raw_type: &str) -> &'static str {
    let t = raw_type.to_ascii_lowercase();
    if t.contains("bigint") || t == "int8" || t == "bigserial" {
        "Int64"
    } else if t.contains("smallint") || t == "int2" || t == "smallserial" {
        "Int16"
    } else if t.contains("int") || t == "serial" {
        "Int32"
    } else if t.contains("real") || t == "float4" {
        "Float32"
    } else if t.contains("double") || t.contains("float") || t.contains("numeric") || t.contains("decimal") {
        "Float64"
    } else if t.contains("bool") || t == "bit" {
        "Bool"
    } else if t == "date" {
        "Date32"
    } else if t.contains("timestamp") || t.contains("datetime") {
        "DateTime64(3, 'UTC')"
    } else {
        "String"
    }
}

pub fn rewrite_sql_for_clickhouse(sql: &str, ch_db: &str, table_to_landing: &HashMap<String, String>) -> String {
    let mut out = sql.trim().trim_end_matches(';').to_string();
    // Rewrite Postgres JSON operators ->> and ->
    let json_text_re = Regex::new(r"([a-zA-Z0-9_.]+)\s*->>\s*'([^']+)'").unwrap();
    out = json_text_re.replace_all(&out, "visitParamExtractString(toString($1), '$2')").to_string();
    let json_obj_re = Regex::new(r"([a-zA-Z0-9_.]+)\s*->\s*'([^']+)'").unwrap();
    out = json_obj_re.replace_all(&out, "visitParamExtractRaw(toString($1), '$2')").to_string();

    for (phys, landing) in table_to_landing {
        let short = phys.split('.').last().unwrap_or(phys);
        let ch_ref = format!("`{ch_db}`.`{landing}`");
        let pat_full = Regex::new(&format!(r"(?i)\b(FROM|JOIN)\s+(?:\x22?{}\x22?\.)?\x22?{}\x22?\b", regex::escape(phys.split('.').next().unwrap_or("public")), regex::escape(short))).unwrap();
        out = pat_full.replace_all(&out, |caps: &regex::Captures| {
            format!("{} {ch_ref}", &caps[1])
        }).to_string();
    }
    out
}

fn inline_ctes(sql: &str, base_name: &str) -> String {
    let trimmed = sql.trim();
    if trimmed.len() < 5 || !trimmed[..4].eq_ignore_ascii_case("WITH") || !trimmed.as_bytes()[4].is_ascii_whitespace() {
        return sql.to_string();
    }
    let bn = base_name.to_ascii_lowercase();
    let comp_code = if bn.contains("p003") || bn.contains("mkn") {
        "P003".to_string()
    } else if bn.contains("p011") || bn.contains("bpi") {
        "P011".to_string()
    } else if let Some(cap) = regex::Regex::new(r"(?i)(p\d{3})").ok().and_then(|re| re.captures(&bn)) {
        cap[1].to_ascii_uppercase()
    } else {
        "P001".to_string()
    };

    let bytes = trimmed.as_bytes();
    let mut i = 4usize;
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    if trimmed[i..].len() >= 9 && trimmed[i..i + 9].eq_ignore_ascii_case("RECURSIVE") {
        i += 9;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
    }

    let mut ctes: Vec<(String, String)> = Vec::new();
    loop {
        let name_start = i;
        while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'"' || bytes[i] == b'`') {
            i += 1;
        }
        let cte_name = trimmed[name_start..i].trim_matches(|c| c == '"' || c == '`').to_ascii_lowercase();
        if cte_name.is_empty() {
            return sql.to_string();
        }
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if trimmed[i..].len() < 2 || !trimmed[i..i + 2].eq_ignore_ascii_case("AS") {
            return sql.to_string();
        }
        i += 2;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'(' {
            return sql.to_string();
        }
        let body_start = i + 1;
        let mut depth = 0i32;
        let mut in_str = false;
        while i < bytes.len() {
            let b = bytes[i];
            if b == b'\'' {
                in_str = !in_str;
            } else if !in_str {
                if b == b'(' {
                    depth += 1;
                } else if b == b')' {
                    depth -= 1;
                    if depth == 0 {
                        break;
                    }
                }
            }
            i += 1;
        }
        if depth != 0 || i >= bytes.len() {
            return sql.to_string();
        }
        let mut body = trimmed[body_start..i].trim().to_string();
        if cte_name == "q_perusahaan" || (body.contains("mhd_lookup") && body.contains("COMPANY-ID")) {
            body = format!("SELECT '{comp_code}' AS kode_perusahaan");
        }
        ctes.push((cte_name, body));
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i < bytes.len() && bytes[i] == b',' {
            i += 1;
            while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            continue;
        }
        break;
    }

    if ctes.is_empty() || i >= bytes.len() {
        return sql.to_string();
    }

    for outer_idx in 0..ctes.len() {
        let target_name = ctes[outer_idx].0.clone();
        let target_body = ctes[outer_idx].1.clone();
        let pat = format!(
            r"(?i)(\bFROM\b|(?:\b[a-zA-Z_]+\s+)?\bJOIN\b)\s+`?{}`?(?:\s+(?:AS\s+)?([a-zA-Z_][a-zA-Z0-9_]*))?\b",
            regex::escape(&target_name)
        );
        if let Ok(re) = regex::Regex::new(&pat) {
            for inner_idx in (outer_idx + 1)..ctes.len() {
                let replaced = re.replace_all(&ctes[inner_idx].1, |caps: &regex::Captures| {
                    let kw = &caps[1];
                    let alias = caps.get(2).map(|m| m.as_str()).unwrap_or(&target_name);
                    format!("{kw} ({target_body}) AS `{alias}`")
                });
                ctes[inner_idx].1 = replaced.into_owned();
            }
        }
    }

    let mut main_sql = trimmed[i..].trim().to_string();
    for (cte_name, cte_body) in &ctes {
        let pat = format!(
            r"(?i)(\bFROM\b|(?:\b[a-zA-Z_]+\s+)?\bJOIN\b)\s+`?{}`?(?:\s+(?:AS\s+)?([a-zA-Z_][a-zA-Z0-9_]*))?\b",
            regex::escape(cte_name)
        );
        if let Ok(re) = regex::Regex::new(&pat) {
            main_sql = re
                .replace_all(&main_sql, |caps: &regex::Captures| {
                    let kw = &caps[1];
                    let alias = caps.get(2).map(|m| m.as_str()).unwrap_or(cte_name.as_str());
                    format!("{kw} ({cte_body}) AS `{alias}`")
                })
                .into_owned();
        }
    }
    main_sql
}

fn find_top_level_kw(sql: &str, start_offset: usize, kw_upper: &str) -> Option<usize> {
    let mut depth = 0i32;
    let mut in_str = false;
    let slice = &sql[start_offset..];
    for (rel_idx, ch) in slice.char_indices() {
        if ch == '\'' {
            in_str = !in_str;
        } else if !in_str {
            if ch == '(' {
                depth += 1;
            } else if ch == ')' {
                depth -= 1;
            } else if depth == 0 {
                let tail = &slice[rel_idx..];
                if tail.len() >= kw_upper.len()
                    && tail.is_char_boundary(kw_upper.len())
                    && tail[..kw_upper.len()].eq_ignore_ascii_case(kw_upper)
                {
                    return Some(start_offset + rel_idx);
                }
            }
        }
    }
    None
}

fn is_sql_clause_kw(tok: &str) -> bool {
    matches!(
        tok.to_ascii_uppercase().as_str(),
        "WHERE"
            | "INNER"
            | "LEFT"
            | "RIGHT"
            | "FULL"
            | "CROSS"
            | "JOIN"
            | "ON"
            | "USING"
            | "GROUP"
            | "ORDER"
            | "HAVING"
            | "LIMIT"
            | "UNION"
            | "FINAL"
            | "PREWHERE"
            | "SETTINGS"
            | "GLOBAL"
            | "ANY"
            | "ALL"
            | "ARRAY"
            | "FORMAT"
            | "AS"
    )
}

fn find_landing_alias(from_onwards: &str, ch_db: &str, landing: &str) -> Option<String> {
    let pat = format!(
        r"(?i)(?:`{}`\.)?`?{}`?\s+(?:AS\s+)?([a-zA-Z_][a-zA-Z0-9_]*)",
        regex::escape(ch_db),
        regex::escape(landing)
    );
    let re = Regex::new(&pat).ok()?;
    for cap in re.captures_iter(from_onwards) {
        if let Some(m) = cap.get(1) {
            let cand = m.as_str();
            if !is_sql_clause_kw(cand) {
                return Some(cand.to_string());
            }
        }
    }
    None
}

fn find_main_from_alias(from_onwards: &str) -> Option<String> {
    let re = Regex::new(
        r"(?i)^\s*FROM\s+(?:`[^`]+`\.)?`?[a-zA-Z_][a-zA-Z0-9_]*`?\s+(?:AS\s+)?([a-zA-Z_][a-zA-Z0-9_]*)",
    )
    .ok()?;
    let cap = re.captures(from_onwards)?;
    let cand = cap.get(1)?.as_str();
    if is_sql_clause_kw(cand) {
        None
    } else {
        Some(cand.to_string())
    }
}

fn split_top_level_commas(s: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut depth = 0i32;
    let mut in_single = false;
    let mut in_backtick = false;
    let mut start = 0usize;
    for (idx, ch) in s.char_indices() {
        match ch {
            '\'' if !in_backtick => in_single = !in_single,
            '`' if !in_single => in_backtick = !in_backtick,
            '(' if !in_single && !in_backtick => depth += 1,
            ')' if !in_single && !in_backtick => {
                if depth > 0 {
                    depth -= 1;
                }
            }
            ',' if !in_single && !in_backtick && depth == 0 => {
                parts.push(s[start..idx].to_string());
                start = idx + 1;
            }
            _ => {}
        }
    }
    if start < s.len() {
        parts.push(s[start..].to_string());
    }
    parts
}

fn coalesce_non_null_string_select_items(sql: &str, non_null_string_cols: &[String]) -> String {
    if non_null_string_cols.is_empty() {
        return sql.to_string();
    }
    let Some(from_pos) = find_top_level_kw(sql, 0, " FROM ") else {
        return sql.to_string();
    };
    let select_part = &sql[..from_pos];
    let from_onwards = &sql[from_pos..];
    let trimmed_sel = select_part.trim_start();
    if trimmed_sel.len() < 7 || !trimmed_sel[..6].eq_ignore_ascii_case("SELECT") {
        return sql.to_string();
    }
    let body = &trimmed_sel[6..];
    let items = split_top_level_commas(body);
    let as_re = Regex::new(r"(?is)^(.*?)\s+AS\s+`?([a-zA-Z0-9_]+)`?\s*$").unwrap();
    let new_items: Vec<String> = items
        .into_iter()
        .map(|raw_item| {
            let item = raw_item.trim();
            if let Some(caps) = as_re.captures(item) {
                let expr = caps[1].trim();
                let alias = caps[2].trim();
                let is_target = non_null_string_cols.iter().any(|c| c.eq_ignore_ascii_case(alias));
                let already_coalesced = expr.to_ascii_lowercase().starts_with("coalesce(")
                    || expr.to_ascii_lowercase().starts_with("ifnull(");
                if is_target && !already_coalesced && !expr.is_empty() {
                    return format!("coalesce({expr}, '') AS {alias}");
                }
            }
            item.to_string()
        })
        .collect();
    format!("SELECT {}{}", new_items.join(", "), from_onwards)
}

fn inject_mv_metadata_cols(
    sql: &str,
    ch_db: &str,
    landing: &str,
    cols: &[String],
    num_tables: usize,
) -> String {
    let Some(from_pos) = find_top_level_kw(sql, 0, " FROM ") else {
        return sql.to_string();
    };
    let select_part = &sql[..from_pos];
    let from_onwards = &sql[from_pos..];

    let mut has_star = false;
    let mut depth = 0i32;
    let mut in_str = false;
    for ch in select_part.chars() {
        if ch == '\'' {
            in_str = !in_str;
        } else if !in_str {
            if ch == '(' {
                depth += 1;
            } else if ch == ')' {
                depth -= 1;
            } else if depth == 0 && ch == '*' {
                has_star = true;
                break;
            }
        }
    }

    let prefix = if let Some(alias) = find_landing_alias(from_onwards, ch_db, landing) {
        format!("{alias}.")
    } else if num_tables <= 1 {
        String::new()
    } else if let Some(from_alias) = find_main_from_alias(from_onwards) {
        format!("{from_alias}.")
    } else {
        format!("`{landing}`.")
    };

    let mut additions: Vec<String> = Vec::new();
    if !cols.iter().any(|c| c.eq_ignore_ascii_case("sync_dt")) {
        additions.push("toTimeZone(now64(3), 'Asia/Jakarta') AS sync_dt".to_string());
    }
    if !has_star {
        if !cols.iter().any(|c| c.eq_ignore_ascii_case("version")) {
            additions.push(format!("{prefix}version AS version"));
        }
        if !cols.iter().any(|c| c.eq_ignore_ascii_case("is_deleted")) {
            additions.push(format!("{prefix}is_deleted AS is_deleted"));
        }
    }

    let aliased_select = alias_qualified_select_items(select_part);
    if additions.is_empty() {
        format!("{aliased_select}{from_onwards}")
    } else {
        format!("{aliased_select}, {}{from_onwards}", additions.join(", "))
    }
}

fn alias_qualified_select_items(select_part: &str) -> String {
    let upper = select_part.to_ascii_uppercase();
    let Some(sel_idx) = upper.find("SELECT") else {
        return select_part.to_string();
    };
    let head = &select_part[..sel_idx + 6];
    let rest = &select_part[sel_idx + 6..];
    let mut items: Vec<String> = Vec::new();
    let mut buf = String::new();
    let mut depth = 0i32;
    let mut in_str = false;
    for ch in rest.chars() {
        if ch == '\'' {
            in_str = !in_str;
            buf.push(ch);
        } else if !in_str {
            match ch {
                '(' => {
                    depth += 1;
                    buf.push(ch);
                }
                ')' => {
                    depth -= 1;
                    buf.push(ch);
                }
                ',' if depth == 0 => {
                    items.push(buf.trim().to_string());
                    buf.clear();
                }
                _ => buf.push(ch),
            }
        } else {
            buf.push(ch);
        }
    }
    if !buf.trim().is_empty() {
        items.push(buf.trim().to_string());
    }
    let qual_re = regex::Regex::new(r"^([a-zA-Z_][a-zA-Z0-9_]*)\.([a-zA-Z_][a-zA-Z0-9_]*)$").unwrap();
    let out: Vec<String> = items
        .into_iter()
        .map(|it| {
            if let Some(cap) = qual_re.captures(&it) {
                format!("{it} AS {}", &cap[2])
            } else {
                it
            }
        })
        .collect();
    format!("{head} {}", out.join(", "))
}

fn add_primary_pk_filters_to_where(
    sql: &str,
    ch_db: &str,
    landing: &str,
    lpks: &[String],
    num_tables: usize,
) -> String {
    if num_tables <= 1 || lpks.is_empty() {
        return sql.to_string();
    }
    let Some(from_pos) = find_top_level_kw(sql, 0, " FROM ") else {
        return sql.to_string();
    };
    let prefix = if let Some(alias) = find_landing_alias(&sql[from_pos..], ch_db, landing) {
        format!("{alias}.")
    } else {
        format!("`{landing}`.")
    };
    let cond = lpks
        .iter()
        .map(|pk| format!("{prefix}`{pk}` IS NOT NULL"))
        .collect::<Vec<_>>()
        .join(" AND ");

    let tail_kws = [" GROUP BY ", " ORDER BY ", " HAVING ", " LIMIT ", " UNION ", " SETTINGS "];
    let tail_pos = tail_kws
        .iter()
        .filter_map(|kw| find_top_level_kw(sql, from_pos, kw))
        .min()
        .unwrap_or(sql.len());

    if let Some(where_pos) = find_top_level_kw(sql, from_pos, " WHERE ").filter(|&p| p < tail_pos) {
        let existing_where = sql[where_pos + 7..tail_pos].trim();
        format!(
            "{} WHERE ({existing_where}) AND {cond}{}",
            &sql[..where_pos],
            &sql[tail_pos..]
        )
    } else {
        format!("{} WHERE {cond}{}", &sql[..tail_pos], &sql[tail_pos..])
    }
}

fn rotate_query_for_trigger(sql: &str, trigger_table: &str) -> String {
    let upper = sql.to_ascii_uppercase();
    let Some(from_pos) = upper.find(" FROM ") else {
        return sql.to_string();
    };
    let select_part = &sql[..from_pos];
    let after_from = &sql[from_pos + 6..];

    let mut tail_pos = after_from.len();
    let mut depth = 0i32;
    let mut in_str = false;
    let ab = after_from.as_bytes();
    let tail_kws = [" WHERE ", " GROUP BY ", " ORDER BY ", " LIMIT ", " HAVING "];
    for idx in 0..ab.len() {
        let b = ab[idx];
        if b == b'\'' {
            in_str = !in_str;
        } else if !in_str {
            if b == b'(' {
                depth += 1;
            } else if b == b')' {
                depth -= 1;
            } else if depth == 0 {
                let rem_up = after_from[idx..].to_ascii_uppercase();
                if tail_kws.iter().any(|k| rem_up.starts_with(k)) {
                    tail_pos = idx;
                    break;
                }
            }
        }
    }
    let from_and_joins = after_from[..tail_pos].trim();
    let tail_part = &after_from[tail_pos..];

    let join_re = regex::Regex::new(r"(?i)\s+(?:(?:INNER|LEFT|RIGHT|FULL|CROSS)\s+(?:OUTER\s+)?)?JOIN\s+").unwrap();
    let mut split_pts: Vec<(usize, usize)> = Vec::new();
    for m in join_re.find_iter(from_and_joins) {
        let mut d = 0i32;
        let mut s = false;
        for &b in &from_and_joins.as_bytes()[..m.start()] {
            if b == b'\'' { s = !s; } else if !s { if b == b'(' { d += 1; } else if b == b')' { d -= 1; } }
        }
        if d == 0 {
            split_pts.push((m.start(), m.end()));
        }
    }
    if split_pts.is_empty() {
        return sql.to_string();
    }

    let orig_from = from_and_joins[..split_pts[0].0].trim();
    if orig_from.to_ascii_lowercase().contains(&trigger_table.to_ascii_lowercase()) {
        return sql.to_string();
    }

    let mut joins: Vec<(&str, &str)> = Vec::new();
    for idx in 0..split_pts.len() {
        let kw = from_and_joins[split_pts[idx].0..split_pts[idx].1].trim();
        let body_end = if idx + 1 < split_pts.len() { split_pts[idx + 1].0 } else { from_and_joins.len() };
        let body = from_and_joins[split_pts[idx].1..body_end].trim();
        joins.push((kw, body));
    }

    let target_idx = joins.iter().position(|(_, body)| {
        let tbl_part = body.split_whitespace().next().unwrap_or("");
        tbl_part.to_ascii_lowercase().contains(&trigger_table.to_ascii_lowercase())
    });
    let Some(tidx) = target_idx else {
        return sql.to_string();
    };

    let (_, target_body) = joins[tidx];
    let on_re = regex::Regex::new(r"(?i)\s+ON\s+").unwrap();
    let (new_from, target_on) = if let Some(m) = on_re.find(target_body) {
        (target_body[..m.start()].trim(), target_body[m.end()..].trim())
    } else {
        (target_body.trim(), "")
    };

    let mut rebuilt = format!("{select_part} FROM {new_from}");
    if target_on.is_empty() {
        rebuilt.push_str(&format!(" CROSS JOIN {orig_from}"));
    } else {
        rebuilt.push_str(&format!(" INNER JOIN {orig_from} ON {target_on}"));
    }
    for (idx, (kw, body)) in joins.iter().enumerate() {
        if idx == tidx {
            continue;
        }
        rebuilt.push_str(&format!(" {kw} {body}"));
    }
    rebuilt.push_str(tail_part);
    rebuilt
}

pub async fn deploy_single_source_pipeline(
    state: &AppState,
    src_spec: &db_drivers::TargetConnSpec,
    tgt_spec: &db_drivers::TargetConnSpec,
    query: &str,
    target_table: &str,
    ch_db: &str,
    deploy_id: &str,
    all_source_ids_csv: &str,
    explicit_pks: &[String],
    tx: &mpsc::Sender<Result<Event, Infallible>>,
) -> Result<(), String> {
    let base_name = load_source_base_name(&state.pg, src_spec).await;
    let clean_target = clean_ident(target_table);
    let phys_tables = extract_query_tables(query);

    send_sse(tx, format!("Inspecting query columns on source [{}] ({base_name})...", src_spec.database));
    let union_semi_re = regex::Regex::new(r"(?i);\s*UNION\b").unwrap();
    let cleaned_query = union_semi_re.replace_all(query.trim().trim_end_matches(';'), "\nUNION").to_string();
    let preview_sql = if db_drivers::normalized_driver(&src_spec.db_type) == "sqlserver" {
        format!("SELECT TOP 0 * FROM ({cleaned_query}) _dwh_q")
    } else {
        format!("SELECT * FROM ({cleaned_query}) _dwh_q LIMIT 1")
    };
    let (mut cols, _) = db_drivers::execute_query_rows(src_spec, &state.ssh, &preview_sql).await?;
    if cols.is_empty() && db_drivers::normalized_driver(&tgt_spec.db_type) == "clickhouse" {
        let ch_cols_sql = format!(
            "SELECT name FROM system.columns WHERE database = '{}' AND table = '{}' ORDER BY position",
            ch_db.replace('\'', "''"),
            clean_target.replace('\'', "''"),
        );
        if let Ok(val) = db_drivers::clickhouse_query_json(tgt_spec, &state.ssh, &ch_cols_sql).await {
            if let Some(arr) = val["data"].as_array() {
                cols = arr
                    .iter()
                    .filter_map(|row| row["name"].as_str())
                    .filter(|n| !n.eq_ignore_ascii_case("sync_dt") && !n.eq_ignore_ascii_case("version") && !n.eq_ignore_ascii_case("is_deleted"))
                    .map(str::to_string)
                    .collect();
                if !cols.is_empty() {
                    send_sse(tx, format!("Source [{base_name}] has 0 rows; reusing {} column(s) from `{ch_db}`.`{clean_target}`.", cols.len()));
                }
            }
        }
    }
    if cols.is_empty() {
        return Err("Query returned 0 columns".into());
    }

    // Collect column types & primary keys from source tables
    let mut col_types: HashMap<String, String> = HashMap::new();
    let mut detected_pks: Vec<String> = Vec::new();
    let mut table_cols_map: HashMap<String, Vec<db_drivers::ColumnDetailedInfo>> = HashMap::new();
    let mut table_pks_map: HashMap<String, Vec<String>> = HashMap::new();

    for pt in &phys_tables {
        let (sc, tb) = pt.split_once('.').unwrap_or(("public", pt.as_str()));
        if let Ok(detailed) = db_drivers::get_table_columns_detailed(src_spec, &state.ssh, sc, tb).await {
            for d in &detailed {
                col_types.insert(d.name.to_ascii_lowercase(), map_type_to_clickhouse(&d.data_type).to_string());
                if d.is_pk && !detected_pks.iter().any(|p| p.eq_ignore_ascii_case(&d.name)) {
                    detected_pks.push(d.name.clone());
                }
            }
            table_cols_map.insert(pt.clone(), detailed);
        }
        if let Ok(pks) = db_drivers::get_primary_keys(src_spec, &state.ssh, sc, tb).await {
            for pk in &pks {
                if !detected_pks.iter().any(|p| p.eq_ignore_ascii_case(pk)) {
                    detected_pks.push(pk.clone());
                }
            }
            table_pks_map.insert(pt.clone(), pks);
        }
    }

    // Resolve final composite PKs matching target columns
    let mut composite_pks: Vec<String> = Vec::new();
    let candidate_pks = if !explicit_pks.is_empty() { explicit_pks } else { &detected_pks };
    for cand in candidate_pks {
        if let Some(matched) = cols.iter().find(|c| c.eq_ignore_ascii_case(cand)) {
            if !composite_pks.contains(matched) {
                composite_pks.push(matched.clone());
            }
        }
    }
    if composite_pks.is_empty() {
        composite_pks.push(cols.first().cloned().unwrap_or_else(|| "id".into()));
    }

    let _ = sqlx::query(
        r#"
        INSERT INTO data_warehouse_pipelines (
            deploy_id, query, source_connection_id, target_table, target_connection_id, target_database, source_connection_ids, created_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,CURRENT_TIMESTAMP)
        ON CONFLICT (deploy_id) DO UPDATE SET
            query=EXCLUDED.query, source_connection_id=EXCLUDED.source_connection_id,
            target_table=EXCLUDED.target_table, target_connection_id=EXCLUDED.target_connection_id,
            target_database=EXCLUDED.target_database, source_connection_ids=EXCLUDED.source_connection_ids
        "#,
    )
    .bind(deploy_id)
    .bind(query)
    .bind(&src_spec.id)
    .bind(&clean_target)
    .bind(&tgt_spec.id)
    .bind(ch_db)
    .bind(all_source_ids_csv)
    .execute(&state.pg)
    .await;

    let tgt_drv = db_drivers::normalized_driver(&tgt_spec.db_type);
    let mut table_to_landing: HashMap<String, String> = HashMap::new();
    let mut all_topics: Vec<String> = Vec::new();
    for pt in &phys_tables {
        let (sc, tb) = pt.split_once('.').unwrap_or(("public", pt.as_str()));
        let landing = format!("cdc_{base_name}_{}_{}", clean_ident(sc), clean_ident(tb));
        all_topics.push(landing.clone());
        table_to_landing.insert(pt.clone(), landing);
    }
    if all_topics.is_empty() {
        all_topics.push(format!("cdc_{base_name}_public_{clean_target}"));
    }

    if tgt_drv == "clickhouse" {
        let _ = db_drivers::clickhouse_execute_raw(tgt_spec, &state.ssh, &format!("CREATE DATABASE IF NOT EXISTS `{ch_db}`")).await;

        let mut ch_cols: Vec<String> = cols
            .iter()
            .map(|c| {
                let is_pk = composite_pks.iter().any(|p| p.eq_ignore_ascii_case(c));
                let base_ty = col_types.get(&c.to_ascii_lowercase()).map(String::as_str).unwrap_or("String");
                if is_pk {
                    format!("`{c}` {base_ty}")
                } else {
                    format!("`{c}` Nullable({base_ty})")
                }
            })
            .collect();
        if !cols.iter().any(|c| c.eq_ignore_ascii_case("sync_dt")) {
            ch_cols.push("`sync_dt` DateTime64(3, 'Asia/Jakarta') DEFAULT now64(3, 'Asia/Jakarta')".into());
        }
        ch_cols.push("`version` UInt64 DEFAULT 0".into());
        ch_cols.push("`is_deleted` UInt8 DEFAULT 0".into());
        let pk_order = composite_pks.iter().map(|p| format!("`{p}`")).collect::<Vec<_>>().join(", ");

        let ddl = format!(
            "CREATE TABLE IF NOT EXISTS `{ch_db}`.`{clean_target}` ({}) ENGINE = ReplacingMergeTree(version) ORDER BY ({pk_order})",
            ch_cols.join(", ")
        );
        db_drivers::clickhouse_execute_raw(tgt_spec, &state.ssh, &ddl).await?;
        if !explicit_pks.is_empty() {
            let _ = db_drivers::clickhouse_execute_raw(
                tgt_spec,
                &state.ssh,
                &format!("ALTER TABLE `{ch_db}`.`{clean_target}` MODIFY ORDER BY ({pk_order})"),
            )
            .await;
        }
        let view_ddl = format!(
            "CREATE OR REPLACE VIEW `{ch_db}`.`v_{clean_target}` AS SELECT * FROM `{ch_db}`.`{clean_target}` FINAL WHERE is_deleted = 0"
        );
        let _ = db_drivers::clickhouse_execute_raw(tgt_spec, &state.ssh, &view_ddl).await;
        send_sse(tx, format!("ClickHouse table `{ch_db}`.`{clean_target}` & view `v_{clean_target}` ready (ORDER BY {pk_order})."));

        // Create landing tables & Materialized Views for all ClickHouse deploys (single-table and JOIN)
        // Use 3 passes so all joined landing tables exist before creating any rotated Materialized View
        // (avoids ClickHouse Code: 60 UNKNOWN_TABLE when HashMap iteration order hits table A before table B),
        // and all MVs exist before initial backfill.
        if !phys_tables.is_empty() {
            // Pass 1: Create all landing tables
            for (pt, landing) in &table_to_landing {
                if let Some(dcols) = table_cols_map.get(pt) {
                    let lpks = table_pks_map.get(pt).cloned().unwrap_or_else(|| vec![dcols.first().map(|c| c.name.clone()).unwrap_or_else(|| "id".into())]);
                    let mut ldefs: Vec<String> = dcols
                        .iter()
                        .map(|dc| {
                            let is_pk = lpks.iter().any(|p| p.eq_ignore_ascii_case(&dc.name));
                            let ty = map_type_to_clickhouse(&dc.data_type);
                            if is_pk { format!("`{}` {ty}", dc.name) } else { format!("`{}` Nullable({ty})", dc.name) }
                        })
                        .collect();
                    ldefs.push("`version` UInt64 DEFAULT 0".into());
                    ldefs.push("`is_deleted` UInt8 DEFAULT 0".into());
                    let lpk_ord = lpks.iter().map(|p| format!("`{p}`")).collect::<Vec<_>>().join(", ");
                    let lddl = format!(
                        "CREATE TABLE IF NOT EXISTS `{ch_db}`.`{landing}` ({}) ENGINE = ReplacingMergeTree(version) ORDER BY ({lpk_ord})",
                        ldefs.join(", ")
                    );
                    let _ = db_drivers::clickhouse_execute_raw(tgt_spec, &state.ssh, &lddl).await;
                }
            }

            // Pass 2: Create all rotated Materialized Views (all landing tables now exist)
            let non_null_str_pks: Vec<String> = composite_pks
                .iter()
                .filter(|c| {
                    let ty = col_types.get(&c.to_ascii_lowercase()).map(String::as_str).unwrap_or("String");
                    ty == "String"
                })
                .cloned()
                .collect();
            for (pt, landing) in &table_to_landing {
                if let Some(dcols) = table_cols_map.get(pt) {
                    let lpks = table_pks_map.get(pt).cloned().unwrap_or_else(|| vec![dcols.first().map(|c| c.name.clone()).unwrap_or_else(|| "id".into())]);
                    let inlined = inline_ctes(&cleaned_query, &base_name);
                    let ch_rewritten = rewrite_sql_for_clickhouse(&inlined, ch_db, &table_to_landing);
                    let rotated = rotate_query_for_trigger(&ch_rewritten, landing);
                    let with_meta = inject_mv_metadata_cols(&rotated, ch_db, landing, &cols, phys_tables.len());
                    let with_coalesce = coalesce_non_null_string_select_items(&with_meta, &non_null_str_pks);
                    let rewritten = add_primary_pk_filters_to_where(&with_coalesce, ch_db, landing, &lpks, phys_tables.len());
                    let mv_name = format!("mv_{clean_target}_{landing}");
                    let _ = db_drivers::clickhouse_execute_raw(
                        tgt_spec,
                        &state.ssh,
                        &format!("DROP VIEW IF EXISTS `{ch_db}`.`{mv_name}`"),
                    )
                    .await;
                    let mv_ddl = format!(
                        "CREATE MATERIALIZED VIEW IF NOT EXISTS `{ch_db}`.`{mv_name}` TO `{ch_db}`.`{clean_target}` AS {rewritten}"
                    );
                    if let Err(e) = db_drivers::clickhouse_execute_raw(tgt_spec, &state.ssh, &mv_ddl).await {
                        tracing::warn!("Failed creating MV `{ch_db}`.`{mv_name}`: {e}");
                        send_sse(tx, format!("WARN: Materialized View `{mv_name}` failed: {e}"));
                    }
                }
            }

            // Pass 3: Direct initial backfill of landing tables from PostgreSQL source with version = 0 so live CDC LSNs always win
            for (pt, landing) in &table_to_landing {
                if let Some(dcols) = table_cols_map.get(pt) {
                    if db_drivers::normalized_driver(&src_spec.db_type) == "postgresql" {
                        let (src_sc, src_tb) = pt.split_once('.').unwrap_or(("public", pt.as_str()));
                        let (src_host, src_port) = if src_spec.use_ssh {
                            let ssh_cfg = crate::infra::ssh_tunnel::SshTunnelConfig {
                                ssh_host: src_spec.ssh_host.clone(),
                                ssh_port: src_spec.ssh_port as u16,
                                ssh_username: src_spec.ssh_username.clone(),
                                ssh_password: src_spec.ssh_password.clone(),
                                ssh_key_file: src_spec.ssh_key_file.clone(),
                                remote_host: src_spec.host.clone(),
                                remote_port: src_spec.port as u16,
                            };
                            let lp = state.ssh.get_or_open_tunnel(&src_spec.id, &ssh_cfg).await.unwrap_or(src_spec.port as u16);
                            ("172.17.0.1".to_string(), lp as i32)
                        } else if src_spec.host == "localhost" || src_spec.host == "127.0.0.1" {
                            ("host.docker.internal".to_string(), src_spec.port)
                        } else {
                            (src_spec.host.clone(), src_spec.port)
                        };
                        let bf_cols: Vec<String> = dcols.iter().map(|c| format!("`{}`", c.name)).collect();
                        let bf_sql = format!(
                            "INSERT INTO `{ch_db}`.`{landing}` ({}, `version`, `is_deleted`) SELECT {}, 0, 0 FROM postgresql('{}:{}', '{}', '{}', '{}', '{}', '{}') SETTINGS session_timezone = 'UTC', max_block_size = 2000, postgresql_connection_pool_size = 1",
                            bf_cols.join(", "),
                            bf_cols.join(", "),
                            src_host,
                            src_port,
                            src_spec.database.replace('\'', "''"),
                            src_tb.replace('\'', "''"),
                            src_spec.username.replace('\'', "''"),
                            src_spec.password.replace('\'', "''"),
                            src_sc.replace('\'', "''"),
                        );
                        if let Err(e) = db_drivers::clickhouse_execute_raw(tgt_spec, &state.ssh, &bf_sql).await {
                            tracing::warn!("Initial backfill `{ch_db}`.`{landing}` failed: {e}");
                            send_sse(tx, format!("WARN: Initial backfill `{landing}` failed: {e}"));
                        }
                    }
                }
            }
            send_sse(tx, "ClickHouse landing tables, rotated Materialized Views & initial backfill ready.");
            let _ = db_drivers::clickhouse_execute_raw(
                tgt_spec,
                &state.ssh,
                &format!("OPTIMIZE TABLE `{ch_db}`.`{clean_target}` FINAL DEDUPLICATE"),
            )
            .await;
        }
    } else if tgt_drv == "postgresql" {
        let schema = if ch_db.trim().is_empty() || ch_db == "default" { "public" } else { ch_db };
        let _ = db_drivers::execute_statement(tgt_spec, &state.ssh, &format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\"")).await;
        let col_defs: Vec<String> = cols
            .iter()
            .map(|c| {
                let ch_ty = col_types.get(&c.to_ascii_lowercase()).map(String::as_str).unwrap_or("String");
                let pg_ty = match ch_ty {
                    "Int64" => "BIGINT",
                    "Int32" => "INTEGER",
                    "Int16" => "SMALLINT",
                    "Float32" => "REAL",
                    "Float64" => "DOUBLE PRECISION",
                    "Decimal(38, 10)" => "NUMERIC",
                    "Bool" | "UInt8" => "BOOLEAN",
                    "Date" | "Date32" => "DATE",
                    t if t.starts_with("DateTime") => "TIMESTAMPTZ",
                    _ => "TEXT",
                };
                format!("\"{c}\" {pg_ty}")
            })
            .chain(std::iter::once("sync_dt TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP".into()))
            .chain(std::iter::once("is_deleted BOOLEAN DEFAULT FALSE".into()))
            .collect();
        let pk_clause = composite_pks.iter().map(|p| format!("\"{p}\"")).collect::<Vec<_>>().join(", ");
        let ddl = format!(
            "CREATE TABLE IF NOT EXISTS \"{schema}\".\"{clean_target}\" ({}, PRIMARY KEY ({pk_clause}))",
            col_defs.join(", ")
        );
        db_drivers::execute_statement(tgt_spec, &state.ssh, &ddl).await?;
        send_sse(tx, format!("PostgreSQL target table `{schema}.{clean_target}` ready."));
    }

    if !wait_debezium_ready(state, tx).await {
        return Err("Debezium is not ready (Kafka/Debezium may be offline or restarting).".into());
    }

    let src_conn_name = format!("source-{base_name}-shared");
    let sink_conn_name = if tgt_drv == "postgresql" {
        format!("sink-postgres-{clean_target}-{deploy_id}")
    } else {
        format!("sink-clickhouse-{clean_target}-{deploy_id}")
    };
    let slot_name = format!("slot_{base_name}_shared");
    let pub_name = format!("pub_slot_{base_name}_shared");

    let mut include_set: HashSet<String> = phys_tables.clone();
    // Merge with existing shared source connector table.include.list
    let base_dbz = state.config.debezium_base_url.trim_end_matches('/');
    let mut need_recreate_slot = false;
    if let Ok(resp) = state.http.get(format!("{base_dbz}/connectors/{src_conn_name}/config")).send().await {
        if resp.status().is_success() {
            if let Ok(cfg) = resp.json::<Value>().await {
                if let Some(prev) = cfg["table.include.list"].as_str() {
                    let prev_set: HashSet<String> = prev
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty() && *s != "public._dbz_heartbeat")
                        .map(str::to_string)
                        .collect();
                    for t in &include_set {
                        if !prev_set.contains(t) {
                            need_recreate_slot = true;
                        }
                    }
                    include_set.extend(prev_set);
                }
            }
        }
    }

    let mut sorted_tbls: Vec<String> = include_set.into_iter().collect();
    sorted_tbls.sort();
    if db_drivers::normalized_driver(&src_spec.db_type) == "postgresql" && !sorted_tbls.iter().any(|t| t == "public._dbz_heartbeat") {
        sorted_tbls.push("public._dbz_heartbeat".to_string());
    }
    let include_list = if sorted_tbls.is_empty() {
        "public.*".to_string()
    } else {
        sorted_tbls.join(",")
    };

    let src_drv = db_drivers::normalized_driver(&src_spec.db_type);
    if src_drv == "postgresql" {
        let _ = db_drivers::execute_statement(
            src_spec,
            &state.ssh,
            "CREATE TABLE IF NOT EXISTS public._dbz_heartbeat (id INT PRIMARY KEY, ts TIMESTAMPTZ NOT NULL)",
        ).await;
        let _ = db_drivers::execute_statement(
            src_spec,
            &state.ssh,
            "INSERT INTO public._dbz_heartbeat (id, ts) VALUES (1, NOW()) ON CONFLICT (id) DO UPDATE SET ts = EXCLUDED.ts",
        ).await;
        let _ = db_drivers::execute_statement(src_spec, &state.ssh, "ALTER SYSTEM SET max_slot_wal_keep_size = '500MB'").await;
        let _ = db_drivers::execute_statement(src_spec, &state.ssh, "SELECT pg_reload_conf()").await;
        for tbl in &phys_tables {
            match tokio::time::timeout(
                std::time::Duration::from_secs(10),
                db_drivers::execute_statement(
                    src_spec,
                    &state.ssh,
                    &format!("ALTER TABLE {tbl} REPLICA IDENTITY FULL"),
                ),
            )
            .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => {
                    send_sse(tx, format!("WARN: Failed setting REPLICA IDENTITY FULL on `{tbl}`: {e}"));
                }
                Err(_) => {
                    send_sse(tx, format!("WARN: Timed out (10s) setting REPLICA IDENTITY FULL on `{tbl}` (table may be locked)."));
                }
            }
            match tokio::time::timeout(
                std::time::Duration::from_secs(10),
                db_drivers::execute_statement(
                    src_spec,
                    &state.ssh,
                    &format!("ALTER PUBLICATION {pub_name} ADD TABLE {tbl}"),
                ),
            )
            .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => {
                    send_sse(tx, format!("WARN: Failed adding `{tbl}` to publication `{pub_name}`: {e}"));
                }
                Err(_) => {
                    send_sse(tx, format!("WARN: Timed out (10s) adding `{tbl}` to publication `{pub_name}` (table may be locked)."));
                }
            }
        }
        if need_recreate_slot {
            let _ = state.http.delete(format!("{base_dbz}/connectors/{src_conn_name}")).send().await;
            let _ = db_drivers::execute_statement(src_spec, &state.ssh, &format!("SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = '{slot_name}' AND active_pid IS NOT NULL")).await;
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            let _ = db_drivers::execute_statement(src_spec, &state.ssh, &format!("SELECT pg_drop_replication_slot('{slot_name}')")).await;
        }
    }

    let (eff_host, eff_port) = if src_spec.use_ssh {
        let ssh_cfg = SshTunnelConfig {
            ssh_host: src_spec.ssh_host.clone(),
            ssh_port: src_spec.ssh_port.max(22) as u16,
            ssh_username: src_spec.ssh_username.clone(),
            ssh_password: src_spec.ssh_password.clone(),
            ssh_key_file: src_spec.ssh_key_file.clone(),
            remote_host: src_spec.host.clone(),
            remote_port: src_spec.port as u16,
        };
        let p = state.ssh.get_or_open_tunnel(&src_spec.id, &ssh_cfg).await?;
        ("127.0.0.1".to_string(), p as i32)
    } else {
        (src_spec.host.clone(), src_spec.port)
    };

    let connector_class = if src_drv == "mysql" || src_drv == "mariadb" {
        "io.debezium.connector.mysql.MySqlConnector"
    } else {
        "io.debezium.connector.postgresql.PostgresConnector"
    };

    let src_cfg = json!({
        "connector.class": connector_class,
        "tasks.max": "1",
        "database.hostname": eff_host,
        "database.port": eff_port.to_string(),
        "database.user": src_spec.username,
        "database.password": src_spec.password,
        "database.dbname": src_spec.database,
        "database.sslmode": if src_spec.ssl_mode.trim().is_empty() { "disable" } else { &src_spec.ssl_mode },
        "database.connect.timeout.ms": "30000",
        "database.server.name": src_conn_name,
        "topic.prefix": src_conn_name,
        "plugin.name": "pgoutput",
        "slot.name": slot_name,
        "publication.name": pub_name,
        "publication.autocreate.mode": "filtered",
        "table.include.list": include_list,
        "heartbeat.interval.ms": "10000",
        "heartbeat.action.query": "INSERT INTO public._dbz_heartbeat (id, ts) VALUES (1, NOW()) ON CONFLICT (id) DO UPDATE SET ts = EXCLUDED.ts",
        "slot.drop.on.stop": "false",
        "time.precision.mode": "connect",
        "decimal.handling.mode": "double",
        "snapshot.mode": "initial",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "true",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "true",
        "transforms": "route,unwrap,rename,castBool,castInt,dropHeartbeat",
        "transforms.route.type": "org.apache.kafka.connect.transforms.RegexRouter",
        "transforms.route.regex": "([^\\.]+)\\.([^\\.]+)\\.([^\\.]+)",
        "transforms.route.replacement": format!("cdc_{base_name}_$2_$3"),
        "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
        "transforms.unwrap.drop.tombstones": "true",
        "transforms.unwrap.delete.handling.mode": "rewrite",
        "transforms.unwrap.add.fields": "lsn",
        "transforms.rename.type": "org.apache.kafka.connect.transforms.ReplaceField$Value",
        "transforms.rename.renames": "__deleted:is_deleted,__lsn:version",
        "transforms.castBool.type": "org.apache.kafka.connect.transforms.Cast$Value",
        "transforms.castBool.spec": "is_deleted:boolean",
        "transforms.castInt.type": "org.apache.kafka.connect.transforms.Cast$Value",
        "transforms.castInt.spec": "is_deleted:int8",
        "transforms.dropHeartbeat.type": "org.apache.kafka.connect.transforms.Filter",
        "transforms.dropHeartbeat.predicate": "isHeartbeat",
        "predicates": "isHeartbeat",
        "predicates.isHeartbeat.type": "org.apache.kafka.connect.transforms.predicates.TopicNameMatches",
        "predicates.isHeartbeat.pattern": ".*_dbz_heartbeat"
    });
    register_connector(state, &src_conn_name, &src_cfg).await?;
    send_sse(tx, format!("Registered source connector `{src_conn_name}`."));

    let topics_csv = all_topics.join(",");
    if tgt_drv == "postgresql" {
        let schema = if ch_db.trim().is_empty() || ch_db == "default" { "public" } else { ch_db };
        let pg_sink_cfg = json!({
            "connector.class": "io.debezium.connector.jdbc.JdbcSinkConnector",
            "tasks.max": "1",
            "topics": topics_csv,
            "connection.url": format!("jdbc:postgresql://{}:{}/{}?currentSchema={schema}", tgt_spec.host, tgt_spec.port, tgt_spec.database),
            "connection.username": tgt_spec.username,
            "connection.password": tgt_spec.password,
            "insert.mode": "upsert",
            "delete.enabled": "true",
            "primary.key.mode": "record_key",
            "schema.evolution": "basic",
            "table.name.format": format!("{schema}.{clean_target}"),
            "errors.tolerance": "all",
            "errors.log.enable": "true",
            "consumer.override.auto.offset.reset": "earliest",
            "transforms": "unwrap",
            "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
            "transforms.unwrap.drop.tombstones": "true",
            "transforms.unwrap.delete.handling.mode": "rewrite"
        });
        register_connector(state, &sink_conn_name, &pg_sink_cfg).await?;
    } else {
        let ch_host = if tgt_spec.host == "localhost" || tgt_spec.host == "127.0.0.1" { "127.0.0.1" } else { &tgt_spec.host };
        let use_landing = !phys_tables.is_empty();
        let base_dbz = state.config.debezium_base_url.trim_end_matches('/');
        let mut merged_topics: Vec<String> = Vec::new();
        let mut merged_topic_map: Vec<String> = Vec::new();
        if let Ok(resp) = state.http.get(format!("{base_dbz}/connectors/{sink_conn_name}/config")).send().await {
            if resp.status().is_success() {
                if let Ok(existing_cfg) = resp.json::<Value>().await {
                    if let Some(ex_topics) = existing_cfg["topics"].as_str() {
                        for t in ex_topics.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                            if !merged_topics.iter().any(|x| x == t) {
                                merged_topics.push(t.to_string());
                            }
                        }
                    }
                    if let Some(ex_map) = existing_cfg["topic2TableMap"].as_str() {
                        for entry in ex_map.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                            if !merged_topic_map.iter().any(|x| x == entry) {
                                merged_topic_map.push(entry.to_string());
                            }
                        }
                    }
                }
            }
        }
        for t in &all_topics {
            if !merged_topics.iter().any(|x| x == t) {
                merged_topics.push(t.clone());
            }
        }
        let final_topics_csv = merged_topics.join(",");
        let mut sink_cfg = json!({
            "connector.class": "com.clickhouse.kafka.connect.ClickHouseSinkConnector",
            "tasks.max": "1",
            "topics": final_topics_csv,
            "hostname": ch_host,
            "port": tgt_spec.port.to_string(),
            "database": ch_db,
            "username": tgt_spec.username,
            "password": tgt_spec.password,
            "clickhouseSettings": "insert_quorum=1",
            "bypassRowBinary": "false",
            "transforms": "unwrap",
            "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
            "transforms.unwrap.drop.tombstones": "true",
            "transforms.unwrap.delete.handling.mode": "rewrite",
            "errors.tolerance": "all",
            "errors.log.enable": "true",
            "errors.log.include.messages": "true",
            "key.converter": "org.apache.kafka.connect.json.JsonConverter",
            "key.converter.schemas.enable": "false",
            "value.converter": "org.apache.kafka.connect.json.JsonConverter",
            "value.converter.schemas.enable": "true",
            "consumer.override.auto.offset.reset": "earliest",
            "consumer.override.enable.auto.commit": "true",
            "consumer.override.auto.commit.interval.ms": "1000"
        });
        if !use_landing {
            for t in &all_topics {
                let entry = format!("{t}={clean_target}");
                if !merged_topic_map.iter().any(|x| x == &entry) {
                    merged_topic_map.push(entry);
                }
            }
            if let Some(obj) = sink_cfg.as_object_mut() {
                obj.insert("topic2TableMap".into(), Value::String(merged_topic_map.join(",")));
            }
        }
        register_connector(state, &sink_conn_name, &sink_cfg).await?;
    }
    send_sse(tx, format!("Registered sink connector `{sink_conn_name}`."));
    send_sse(tx, "Pipeline deployment completed successfully.");
    Ok(())
}

pub(super) async fn deploy_pipeline(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let (tx, rx) = mpsc::channel::<Result<Event, Infallible>>(64);
    tokio::spawn(async move {
        let target_table = body["targetTable"].as_str().unwrap_or("dwh_table").to_string();
        let clean_tgt = clean_ident(&target_table);
        let query = body["query"].as_str().unwrap_or("").to_string();

        let mut deploy_id = body["deployId"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .map(str::to_string)
            .unwrap_or_default();

        if deploy_id.is_empty() {
            // Auto-reuse existing deployId if (targetTable, normalizedQuery) matches
            let norm_q = normalize_sql_for_match(&query);
            if let Ok(rows) = sqlx::query("SELECT deploy_id, query FROM data_warehouse_pipelines WHERE target_table = $1")
                .bind(&clean_tgt)
                .fetch_all(&state.pg)
                .await
            {
                for r in rows {
                    let existing_q: String = r.try_get("query").unwrap_or_default();
                    if normalize_sql_for_match(&existing_q) == norm_q {
                        deploy_id = r.try_get("deploy_id").unwrap_or_default();
                        break;
                    }
                }
            }
            if deploy_id.is_empty() {
                deploy_id = Utc::now().timestamp_millis().to_string();
            }
        }

        let explicit_pks: Vec<String> = body["primaryKeys"]
            .as_str()
            .unwrap_or("")
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();

        let ch_db = body["targetDatabase"]
            .as_str()
            .or(body["targetSchema"].as_str())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("default")
            .to_string();

        let tgt_spec = match resolve_conn_val(&state, &body["targetConnection"]).await {
            Ok(s) => s,
            Err(e) => {
                send_sse(&tx, format!("DEPLOYMENT FAILED: Target connection error: {e}"));
                return;
            }
        };

        let mut sources = Vec::new();
        if let Some(arr) = body["sourceConnections"].as_array() {
            for item in arr {
                if let Ok(s) = resolve_conn_val(&state, item).await {
                    sources.push(s);
                }
            }
        }
        if sources.is_empty() && body["sourceConnection"].is_object() {
            if let Ok(s) = resolve_conn_val(&state, &body["sourceConnection"]).await {
                sources.push(s);
            }
        }
        if sources.is_empty() {
            send_sse(&tx, "DEPLOYMENT FAILED: No valid source connection provided");
            return;
        }

        let all_ids_csv = sources.iter().map(|s| s.id.as_str()).collect::<Vec<_>>().join(",");
        let total = sources.len();
        for src in sources {
            if let Err(e) = deploy_single_source_pipeline(
                &state,
                &src,
                &tgt_spec,
                &query,
                &target_table,
                &ch_db,
                &deploy_id,
                &all_ids_csv,
                &explicit_pks,
                &tx,
            )
            .await
            {
                send_sse(&tx, format!("Source [{}] error: {e}", src.database));
                if total == 1 {
                    send_sse(&tx, format!("DEPLOYMENT FAILED: {e}"));
                    return;
                }
            }
        }
    });

    Sse::new(ReceiverStream::new(rx)).keep_alive(KeepAlive::default())
}
