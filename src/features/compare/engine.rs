use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};

use crate::infra::db_drivers::{self, ColumnDetailedInfo, TargetConnSpec};
use crate::infra::ssh_tunnel::SshTunnelManager;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffRow {
    pub row_key: String,
    pub status: String, // "MATCH" | "DIFFERENT" | "SOURCE_ONLY" | "TARGET_ONLY"
    pub cells: Map<String, Value>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ColumnDiff {
    pub column_name: String,
    pub status: String, // "IDENTICAL" | "DIFFERENT" | "SOURCE_ONLY" | "TARGET_ONLY"
    pub source_type: Option<String>,
    pub target_type: Option<String>,
    pub source_nullable: Option<String>,
    pub target_nullable: Option<String>,
    pub source_size: Option<i64>,
    pub target_size: Option<i64>,
    pub primary_key_source: bool,
    pub primary_key_target: bool,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaCompareResult {
    pub table_name: String,
    pub status: String,
    pub column_diffs: Vec<ColumnDiff>,
}

#[derive(Clone, Debug)]
pub struct CompareOutput {
    pub columns: Vec<String>,
    pub rows: Vec<DiffRow>,
    pub total_source_rows: usize,
    pub total_target_rows: usize,
    pub match_count: usize,
    pub different_count: usize,
    pub source_only_count: usize,
    pub target_only_count: usize,
}

pub fn norm_scalar(v: &Value) -> String {
    match v {
        Value::Null => "".to_string(),
        Value::String(s) => s.trim().to_string(),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i.to_string()
            } else if let Some(u) = n.as_u64() {
                u.to_string()
            } else if let Some(f) = n.as_f64() {
                if (f.fract()).abs() < 1e-9 && f.abs() < 9e15 {
                    format!("{}", f as i64)
                } else {
                    format!("{f}")
                }
            } else {
                n.to_string()
            }
        }
        Value::Bool(b) => b.to_string(),
        other => other.to_string(),
    }
}

pub fn normalized_equals(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Null, _) | (_, Value::Null) => false,
        (Value::Bool(ba), Value::Bool(bb)) => ba == bb,
        (Value::Bool(ba), Value::Number(nb)) => (*ba as i64) == nb.as_i64().unwrap_or(-1),
        (Value::Number(na), Value::Bool(bb)) => na.as_i64().unwrap_or(-1) == (*bb as i64),
        (Value::Bool(ba), Value::String(sb)) => {
            let s = sb.trim();
            (*ba && (s.eq_ignore_ascii_case("true") || s == "1"))
                || (!*ba && (s.eq_ignore_ascii_case("false") || s == "0"))
        }
        (Value::String(sa), Value::Bool(bb)) => {
            let s = sa.trim();
            (*bb && (s.eq_ignore_ascii_case("true") || s == "1"))
                || (!*bb && (s.eq_ignore_ascii_case("false") || s == "0"))
        }
        _ => {
            let sa = norm_scalar(a);
            let sb = norm_scalar(b);
            if sa.eq_ignore_ascii_case(&sb) {
                return true;
            }
            // Strip trailing ".0" / ".000" on timestamp strings (e.g. "2026-06-18 10:00:00.0" == "2026-06-18 10:00:00")
            let sa_ts = sa.strip_suffix(".000").or_else(|| sa.strip_suffix(".0")).unwrap_or(&sa);
            let sb_ts = sb.strip_suffix(".000").or_else(|| sb.strip_suffix(".0")).unwrap_or(&sb);
            if sa_ts.eq_ignore_ascii_case(sb_ts) {
                return true;
            }
            // Numeric string comparison via Decimal (e.g. "10.00" == "10")
            if let (Ok(da), Ok(db)) = (
                sa.parse::<rust_decimal::Decimal>(),
                sb.parse::<rust_decimal::Decimal>(),
            ) {
                return da.normalize() == db.normalize();
            }
            false
        }
    }
}

fn build_row_key(row: &Map<String, Value>, pks: &[String], all_cols: &[String], fallback_idx: usize) -> String {
    let keys: &[String] = if !pks.is_empty() { pks } else if !all_cols.is_empty() { all_cols } else { return format!("row_{fallback_idx}"); };
    keys.iter()
        .map(|pk| {
            let v = find_ci(row, pk).unwrap_or(&Value::Null);
            if v.is_null() { "<NULL>".to_string() } else { norm_scalar(v) }
        })
        .collect::<Vec<_>>()
        .join("|")
}

fn find_ci<'a>(row: &'a Map<String, Value>, key: &str) -> Option<&'a Value> {
    if let Some(v) = row.get(key) {
        return Some(v);
    }
    row.iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
        .map(|(_, v)| v)
}

pub fn compare_datasets(
    src_cols: Vec<String>,
    src_rows: Vec<Map<String, Value>>,
    tgt_cols: Vec<String>,
    tgt_rows: Vec<Map<String, Value>>,
    primary_keys: &[String],
    exclude_columns: &[String],
    return_matched_rows: bool,
) -> CompareOutput {
    let excl: HashSet<String> = exclude_columns.iter().map(|s| s.to_ascii_lowercase()).collect();

    let mut all_cols = Vec::new();
    let mut seen = HashSet::new();
    for c in src_cols.iter().chain(tgt_cols.iter()) {
        let lower = c.to_ascii_lowercase();
        if !excl.contains(&lower) && seen.insert(lower) {
            all_cols.push(c.clone());
        }
    }

    let mut tgt_map: HashMap<String, Map<String, Value>> = HashMap::with_capacity(tgt_rows.len());
    let mut tgt_keys_order: Vec<String> = Vec::with_capacity(tgt_rows.len());
    for (i, r) in tgt_rows.iter().enumerate() {
        let k = build_row_key(r, primary_keys, &all_cols, i);
        tgt_keys_order.push(k.clone());
        tgt_map.insert(k, r.clone());
    }

    let mut matched_tgt_keys: HashSet<String> = HashSet::new();
    let mut out_rows: Vec<DiffRow> = Vec::new();
    let mut match_count = 0usize;
    let mut different_count = 0usize;
    let mut source_only_count = 0usize;
    let mut target_only_count = 0usize;

    for (i, sr) in src_rows.iter().enumerate() {
        let k = build_row_key(sr, primary_keys, &all_cols, i);
        if let Some(tr) = tgt_map.get(&k) {
            matched_tgt_keys.insert(k.clone());
            let mut has_diff = false;
            let mut cells = Map::new();
            for col in &all_cols {
                let sv = find_ci(sr, col).cloned().unwrap_or(Value::Null);
                let tv = find_ci(tr, col).cloned().unwrap_or(Value::Null);
                let is_diff = !normalized_equals(&sv, &tv);
                if is_diff {
                    has_diff = true;
                }
                cells.insert(
                    col.clone(),
                    json!({
                        "sourceValue": sv,
                        "targetValue": tv,
                        "isDifferent": is_diff
                    }),
                );
            }
            if has_diff {
                different_count += 1;
                out_rows.push(DiffRow {
                    row_key: k,
                    status: "DIFFERENT".to_string(),
                    cells,
                });
            } else {
                match_count += 1;
                if return_matched_rows {
                    out_rows.push(DiffRow {
                        row_key: k,
                        status: "MATCH".to_string(),
                        cells,
                    });
                }
            }
        } else {
            source_only_count += 1;
            let mut cells = Map::new();
            for col in &all_cols {
                let sv = find_ci(sr, col).cloned().unwrap_or(Value::Null);
                cells.insert(
                    col.clone(),
                    json!({
                        "sourceValue": sv,
                        "targetValue": Value::Null,
                        "isDifferent": true
                    }),
                );
            }
            out_rows.push(DiffRow {
                row_key: k,
                status: "SOURCE_ONLY".to_string(),
                cells,
            });
        }
    }

    for k in tgt_keys_order {
        if matched_tgt_keys.contains(&k) {
            continue;
        }
        if let Some(tr) = tgt_map.get(&k) {
            target_only_count += 1;
            let mut cells = Map::new();
            for col in &all_cols {
                let tv = find_ci(tr, col).cloned().unwrap_or(Value::Null);
                cells.insert(
                    col.clone(),
                    json!({
                        "sourceValue": Value::Null,
                        "targetValue": tv,
                        "isDifferent": true
                    }),
                );
            }
            out_rows.push(DiffRow {
                row_key: k,
                status: "TARGET_ONLY".to_string(),
                cells,
            });
        }
    }

    CompareOutput {
        columns: all_cols,
        rows: out_rows,
        total_source_rows: src_rows.len(),
        total_target_rows: tgt_rows.len(),
        match_count,
        different_count,
        source_only_count,
        target_only_count,
    }
}

pub fn build_query_for_compare(
    spec: &TargetConnSpec,
    table_name: Option<&str>,
    custom_query: Option<&str>,
    sort_columns: &[String],
) -> Result<String, String> {
    if let Some(q) = custom_query.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(q.trim_end_matches(';').to_string());
    }
    let tbl = table_name
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "tableName atau customQuery wajib diisi.".to_string())?;
    let qualified = db_drivers::format_qualified_table(spec, "", tbl);
    let mut sql = format!("SELECT * FROM {qualified}");
    if !sort_columns.is_empty() {
        sql.push_str(&format!(" ORDER BY {}", sort_columns.join(", ")));
    }
    Ok(sql)
}

pub async fn schema_compare_table(
    src_spec: &TargetConnSpec,
    tgt_spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    table_name: &str,
) -> Result<SchemaCompareResult, String> {
    let src_cols = db_drivers::get_table_columns_detailed(src_spec, ssh_mgr, "", table_name).await?;
    let tgt_cols = db_drivers::get_table_columns_detailed(tgt_spec, ssh_mgr, "", table_name).await?;

    let src_map: HashMap<String, ColumnDetailedInfo> = src_cols
        .iter()
        .map(|c| (c.name.to_ascii_lowercase(), c.clone()))
        .collect();
    let tgt_map: HashMap<String, ColumnDetailedInfo> = tgt_cols
        .iter()
        .map(|c| (c.name.to_ascii_lowercase(), c.clone()))
        .collect();

    let mut ordered_names = Vec::new();
    let mut seen = HashSet::new();
    for c in src_cols.iter().chain(tgt_cols.iter()) {
        let k = c.name.to_ascii_lowercase();
        if seen.insert(k) {
            ordered_names.push(c.name.clone());
        }
    }

    let mut overall_status = if src_cols.is_empty() && !tgt_cols.is_empty() {
        "TARGET_ONLY"
    } else if !src_cols.is_empty() && tgt_cols.is_empty() {
        "SOURCE_ONLY"
    } else {
        "IDENTICAL"
    };

    let mut diffs = Vec::new();
    for cname in ordered_names {
        let lower = cname.to_ascii_lowercase();
        let sc = src_map.get(&lower);
        let tc = tgt_map.get(&lower);
        match (sc, tc) {
            (Some(s), Some(t)) => {
                let is_diff = !s.data_type.eq_ignore_ascii_case(&t.data_type)
                    || s.nullable != t.nullable
                    || s.is_pk != t.is_pk
                    || s.column_size != t.column_size;
                if is_diff && overall_status == "IDENTICAL" {
                    overall_status = "DIFFERENT";
                }
                diffs.push(ColumnDiff {
                    column_name: s.name.clone(),
                    status: if is_diff { "DIFFERENT" } else { "IDENTICAL" }.to_string(),
                    source_type: Some(s.data_type.clone()),
                    target_type: Some(t.data_type.clone()),
                    source_nullable: Some(if s.nullable { "YES" } else { "NO" }.to_string()),
                    target_nullable: Some(if t.nullable { "YES" } else { "NO" }.to_string()),
                    source_size: s.column_size,
                    target_size: t.column_size,
                    primary_key_source: s.is_pk,
                    primary_key_target: t.is_pk,
                });
            }
            (Some(s), None) => {
                if overall_status == "IDENTICAL" {
                    overall_status = "DIFFERENT";
                }
                diffs.push(ColumnDiff {
                    column_name: s.name.clone(),
                    status: "SOURCE_ONLY".to_string(),
                    source_type: Some(s.data_type.clone()),
                    target_type: None,
                    source_nullable: Some(if s.nullable { "YES" } else { "NO" }.to_string()),
                    target_nullable: None,
                    source_size: s.column_size,
                    target_size: None,
                    primary_key_source: s.is_pk,
                    primary_key_target: false,
                });
            }
            (None, Some(t)) => {
                if overall_status == "IDENTICAL" {
                    overall_status = "DIFFERENT";
                }
                diffs.push(ColumnDiff {
                    column_name: t.name.clone(),
                    status: "TARGET_ONLY".to_string(),
                    source_type: None,
                    target_type: Some(t.data_type.clone()),
                    source_nullable: None,
                    target_nullable: Some(if t.nullable { "YES" } else { "NO" }.to_string()),
                    source_size: None,
                    target_size: t.column_size,
                    primary_key_source: false,
                    primary_key_target: t.is_pk,
                });
            }
            (None, None) => {}
        }
    }

    Ok(SchemaCompareResult {
        table_name: table_name.to_string(),
        status: overall_status.to_string(),
        column_diffs: diffs,
    })
}

/// Merge rows fetched from multiple source connections using the same query.
/// Rows sharing the same primary key(s) have their numeric non-PK columns summed
/// (ideal for count/aggregate reconciliation across sharded PT databases like P008 CMU+CMU2+CMU3).
pub fn merge_multi_source_rows(
    datasets: Vec<(Vec<String>, Vec<Map<String, Value>>)>,
    primary_keys: &[String],
) -> (Vec<String>, Vec<Map<String, Value>>) {
    if datasets.is_empty() {
        return (Vec::new(), Vec::new());
    }
    if datasets.len() == 1 {
        return datasets.into_iter().next().unwrap();
    }

    let mut cols: Vec<String> = Vec::new();
    for (dc, _) in &datasets {
        for c in dc {
            if !cols.iter().any(|existing| existing.eq_ignore_ascii_case(c)) {
                cols.push(c.clone());
            }
        }
    }

    let key_cols: Vec<String> = if !primary_keys.is_empty() {
        primary_keys.to_vec()
    } else if let Some(first_col) = cols.first() {
        vec![first_col.clone()]
    } else {
        Vec::new()
    };

    let is_key_col = |name: &str| -> bool {
        key_cols.iter().any(|k| k.eq_ignore_ascii_case(name))
    };

    let mut merged: Vec<Map<String, Value>> = Vec::new();
    let mut key_to_idx: HashMap<String, usize> = HashMap::new();

    for (_, rows) in datasets {
        for row in rows {
            let key = if key_cols.is_empty() {
                String::new()
            } else {
                key_cols
                    .iter()
                    .map(|k| {
                        row.iter()
                            .find(|(rk, _)| rk.eq_ignore_ascii_case(k))
                            .map(|(_, v)| norm_scalar(v))
                            .unwrap_or_default()
                    })
                    .collect::<Vec<_>>()
                    .join("||")
            };

            if let Some(&idx) = key_to_idx.get(&key) {
                let target_row = &mut merged[idx];
                for (k, v) in row {
                    if is_key_col(&k) {
                        continue;
                    }
                    let existing_key = target_row
                        .keys()
                        .find(|ek| ek.eq_ignore_ascii_case(&k))
                        .cloned();
                    if let Some(ek) = existing_key {
                        let cur = target_row.get(&ek).cloned().unwrap_or(Value::Null);
                        let sum_val = match (parse_num(&cur), parse_num(&v)) {
                            (Some((ia, fa, is_int_a)), Some((ib, fb, is_int_b))) => {
                                if is_int_a && is_int_b {
                                    json!(ia + ib)
                                } else {
                                    json!(fa + fb)
                                }
                            }
                            _ => cur,
                        };
                        target_row.insert(ek, sum_val);
                    } else {
                        target_row.insert(k, v);
                    }
                }
            } else {
                let idx = merged.len();
                key_to_idx.insert(key, idx);
                merged.push(row);
            }
        }
    }

    (cols, merged)
}

fn parse_num(v: &Value) -> Option<(i64, f64, bool)> {
    match v {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some((i, i as f64, true))
            } else {
                n.as_f64().map(|f| (f as i64, f, false))
            }
        }
        Value::String(s) => {
            let t = s.trim();
            if t.is_empty() {
                return None;
            }
            if let Ok(i) = t.parse::<i64>() {
                Some((i, i as f64, true))
            } else if let Ok(f) = t.parse::<f64>() {
                Some((f as i64, f, false))
            } else {
                None
            }
        }
        _ => None,
    }
}

