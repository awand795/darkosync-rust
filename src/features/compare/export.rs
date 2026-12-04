use rust_xlsxwriter::{Color, Format, Workbook};
use serde_json::Value;
use std::collections::BTreeSet;
use super::engine::{norm_scalar, CompareOutput};
use crate::infra::db_drivers::{self, TargetConnSpec};

pub fn export_excel_bytes(out: &CompareOutput, filter_status: &str) -> Result<Vec<u8>, String> {
    let mut wb = Workbook::new();
    let ws = wb.add_worksheet();
    let header_fmt = Format::new()
        .set_bold()
        .set_background_color(Color::RGB(0x1E293B))
        .set_font_color(Color::White);

    ws.write_string_with_format(0, 0, "Row Key", &header_fmt).map_err(|e| format!("{e}"))?;
    ws.write_string_with_format(0, 1, "Status", &header_fmt).map_err(|e| format!("{e}"))?;
    for (ci, col) in out.columns.iter().enumerate() {
        ws.write_string_with_format(0, (ci + 2) as u16, col, &header_fmt)
            .map_err(|e| format!("{e}"))?;
    }

    let filter = filter_status.trim().to_ascii_uppercase();
    let mut r_idx = 1u32;
    for row in &out.rows {
        if filter != "ALL" && !filter.is_empty() && row.status != filter {
            continue;
        }
        ws.write_string(r_idx, 0, &row.row_key).map_err(|e| format!("{e}"))?;
        ws.write_string(r_idx, 1, &row.status).map_err(|e| format!("{e}"))?;
        for (ci, col) in out.columns.iter().enumerate() {
            let text = if let Some(cell) = row.cells.get(col) {
                let sv = cell.get("sourceValue").map(norm_scalar).unwrap_or_default();
                let tv = cell.get("targetValue").map(norm_scalar).unwrap_or_default();
                if cell.get("isDifferent").and_then(|b| b.as_bool()).unwrap_or(false) && row.status == "DIFFERENT" {
                    format!("{sv} -> {tv}")
                } else if row.status == "TARGET_ONLY" {
                    tv
                } else {
                    sv
                }
            } else {
                String::new()
            };
            ws.write_string(r_idx, (ci + 2) as u16, &text).map_err(|e| format!("{e}"))?;
        }
        r_idx += 1;
    }

    wb.save_to_buffer().map_err(|e| format!("{e}"))
}

pub fn export_pdf_bytes(out: &CompareOutput, filter_status: &str) -> Vec<u8> {
    let filter = filter_status.trim().to_ascii_uppercase();
    let mut lines = vec![
        format!(
            "DarkoSync Data Compare Export (Filter: {})",
            if filter.is_empty() { "ALL" } else { &filter }
        ),
        format!(
            "Source: {} | Target: {} | Match: {} | Diff: {} | SourceOnly: {} | TargetOnly: {}",
            out.total_source_rows,
            out.total_target_rows,
            out.match_count,
            out.different_count,
            out.source_only_count,
            out.target_only_count
        ),
        "-".repeat(90),
    ];

    for row in &out.rows {
        if filter != "ALL" && !filter.is_empty() && row.status != filter {
            continue;
        }
        let preview_cols: Vec<String> = out
            .columns
            .iter()
            .take(5)
            .map(|c| {
                let sv = row
                    .cells
                    .get(c)
                    .and_then(|v| v.get("sourceValue"))
                    .map(norm_scalar)
                    .unwrap_or_default();
                format!("{c}={sv}")
            })
            .collect();
        lines.push(format!("[{}] {} | {}", row.status, row.row_key, preview_cols.join(", ")));
        if lines.len() >= 45 {
            break;
        }
    }

    build_simple_pdf(&lines)
}

fn build_simple_pdf(lines: &[String]) -> Vec<u8> {
    let mut content = String::from("BT\n/F1 9 Tf\n40 770 Td\n14 TL\n");
    for line in lines {
        let escaped = line
            .replace('\\', "\\\\")
            .replace('(', "\\(")
            .replace(')', "\\)");
        let ascii: String = escaped.chars().map(|c| if c.is_ascii() { c } else { '?' }).collect();
        content.push_str(&format!("({ascii}) Tj T*\n"));
    }
    content.push_str("ET\n");

    let mut pdf = Vec::new();
    let mut offsets = Vec::new();
    pdf.extend_from_slice(b"%PDF-1.4\n");

    let objs = [
        "1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n".to_string(),
        "2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n".to_string(),
        "3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >>\nendobj\n".to_string(),
        format!(
            "4 0 obj\n<< /Length {} >>\nstream\n{}endstream\nendobj\n",
            content.len(),
            content
        ),
        "5 0 obj\n<< /Type /Font /Subtype /Type1 /BaseFont /Courier >>\nendobj\n".to_string(),
    ];

    for o in &objs {
        offsets.push(pdf.len());
        pdf.extend_from_slice(o.as_bytes());
    }
    let xref_pos = pdf.len();
    pdf.extend_from_slice(format!("xref\n0 {}\n0000000000 65535 f \n", objs.len() + 1).as_bytes());
    for off in offsets {
        pdf.extend_from_slice(format!("{off:010} 00000 n \n").as_bytes());
    }
    pdf.extend_from_slice(
        format!(
            "trailer\n<< /Size {} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n",
            objs.len() + 1
        )
        .as_bytes(),
    );
    pdf
}

pub fn build_sync_statements(
    tgt_spec: &TargetConnSpec,
    table_name: &str,
    primary_keys: &[String],
    out: &CompareOutput,
) -> Result<(Vec<String>, usize, usize, usize), String> {
    let qualified = db_drivers::format_qualified_table(tgt_spec, "", table_name);
    let mut stmts = Vec::new();
    let mut ins = 0usize;
    let mut upd = 0usize;
    let mut del = 0usize;

    let pk_set: BTreeSet<String> = primary_keys.iter().map(|s| s.to_ascii_lowercase()).collect();

    for row in &out.rows {
        match row.status.as_str() {
            "SOURCE_ONLY" => {
                let cols_str = out.columns.join(", ");
                let vals_str = out
                    .columns
                    .iter()
                    .map(|c| {
                        let sv = row.cells.get(c).and_then(|v| v.get("sourceValue")).unwrap_or(&Value::Null);
                        db_drivers::value_to_sql_literal(sv)
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                stmts.push(format!("INSERT INTO {qualified} ({cols_str}) VALUES ({vals_str})"));
                ins += 1;
            }
            "DIFFERENT" => {
                let sets: Vec<String> = out
                    .columns
                    .iter()
                    .filter(|c| !pk_set.contains(&c.to_ascii_lowercase()))
                    .map(|c| {
                        let sv = row.cells.get(c).and_then(|v| v.get("sourceValue")).unwrap_or(&Value::Null);
                        format!("{c} = {}", db_drivers::value_to_sql_literal(sv))
                    })
                    .collect();
                if sets.is_empty() {
                    continue;
                }
                let wheres: Vec<String> = primary_keys
                    .iter()
                    .map(|pk| {
                        let sv = row
                            .cells
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case(pk))
                            .and_then(|(_, v)| v.get("sourceValue"))
                            .unwrap_or(&Value::Null);
                        format!("{pk} = {}", db_drivers::value_to_sql_literal(sv))
                    })
                    .collect();
                stmts.push(format!("UPDATE {qualified} SET {} WHERE {}", sets.join(", "), wheres.join(" AND ")));
                upd += 1;
            }
            "TARGET_ONLY" => {
                let wheres: Vec<String> = primary_keys
                    .iter()
                    .map(|pk| {
                        let tv = row
                            .cells
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case(pk))
                            .and_then(|(_, v)| v.get("targetValue"))
                            .unwrap_or(&Value::Null);
                        format!("{pk} = {}", db_drivers::value_to_sql_literal(tv))
                    })
                    .collect();
                stmts.push(format!("DELETE FROM {qualified} WHERE {}", wheres.join(" AND ")));
                del += 1;
            }
            _ => {}
        }
    }

    Ok((stmts, ins, upd, del))
}
