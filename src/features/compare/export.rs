use rust_xlsxwriter::{Color, Format, Workbook};
use serde_json::Value;
use std::collections::BTreeSet;
use super::engine::{norm_scalar, CompareOutput};
use crate::infra::db_drivers::{self, TargetConnSpec};

pub fn export_excel_bytes(out: &CompareOutput, filter_status: &str) -> Result<Vec<u8>, String> {
    let mut wb = Workbook::new();
    let header_fmt = Format::new()
        .set_bold()
        .set_background_color(Color::RGB(0x1E293B))
        .set_font_color(Color::White);
    let diff_fmt = Format::new().set_background_color(Color::RGB(0xFEF3C7));
    let src_fmt = Format::new().set_background_color(Color::RGB(0xDBEAFE));
    let tgt_fmt = Format::new().set_background_color(Color::RGB(0xFCE7F3));

    // Sheet 1: Summary
    let sum_ws = wb.add_worksheet();
    let _ = sum_ws.set_name("Summary");
    let _ = sum_ws.write_string_with_format(0, 0, "Metric", &header_fmt);
    let _ = sum_ws.write_string_with_format(0, 1, "Count", &header_fmt);
    let metrics = [
        ("Total Source Rows", out.total_source_rows),
        ("Total Target Rows", out.total_target_rows),
        ("Match", out.match_count),
        ("Different", out.different_count),
        ("Source Only", out.source_only_count),
        ("Target Only", out.target_only_count),
    ];
    for (idx, (k, v)) in metrics.iter().enumerate() {
        let r = (idx + 1) as u32;
        let _ = sum_ws.write_string(r, 0, *k);
        let _ = sum_ws.write_number(r, 1, *v as f64);
    }

    let filter = filter_status.trim().to_ascii_uppercase();
    let sheets: [(&str, Option<&str>); 4] = [
        ("All Rows", if filter == "ALL" || filter.is_empty() { None } else { Some(filter.as_str()) }),
        ("Different", Some("DIFFERENT")),
        ("Source Only", Some("SOURCE_ONLY")),
        ("Target Only", Some("TARGET_ONLY")),
    ];

    for (sname, st_filter) in sheets {
        let ws = wb.add_worksheet();
        let _ = ws.set_name(sname);
        let _ = ws.set_freeze_panes(1, 0);
        ws.write_string_with_format(0, 0, "Row Key", &header_fmt).map_err(|e| format!("{e}"))?;
        ws.write_string_with_format(0, 1, "Status", &header_fmt).map_err(|e| format!("{e}"))?;
        for (ci, col) in out.columns.iter().enumerate() {
            ws.write_string_with_format(0, (ci + 2) as u16, col, &header_fmt)
                .map_err(|e| format!("{e}"))?;
        }
        let mut r_idx = 1u32;
        for row in &out.rows {
            if let Some(f) = st_filter {
                if row.status != f { continue; }
            }
            let row_fmt = match row.status.as_str() {
                "DIFFERENT" => Some(&diff_fmt),
                "SOURCE_ONLY" => Some(&src_fmt),
                "TARGET_ONLY" => Some(&tgt_fmt),
                _ => None,
            };
            if let Some(fmt) = row_fmt {
                ws.write_string_with_format(r_idx, 0, &row.row_key, fmt).map_err(|e| format!("{e}"))?;
                ws.write_string_with_format(r_idx, 1, &row.status, fmt).map_err(|e| format!("{e}"))?;
            } else {
                ws.write_string(r_idx, 0, &row.row_key).map_err(|e| format!("{e}"))?;
                ws.write_string(r_idx, 1, &row.status).map_err(|e| format!("{e}"))?;
            }
            for (ci, col) in out.columns.iter().enumerate() {
                let text = if let Some(cell) = row.cells.get(col) {
                    let sv = cell.get("sourceValue").map(norm_scalar).unwrap_or_default();
                    let tv = cell.get("targetValue").map(norm_scalar).unwrap_or_default();
                    if cell.get("isDifferent").and_then(|b| b.as_bool()).unwrap_or(false) && row.status == "DIFFERENT" {
                        format!("[SRC] {sv}\n[TGT] {tv}")
                    } else if row.status == "TARGET_ONLY" {
                        tv
                    } else {
                        sv
                    }
                } else {
                    String::new()
                };
                if let Some(fmt) = row_fmt {
                    ws.write_string_with_format(r_idx, (ci + 2) as u16, &text, fmt).map_err(|e| format!("{e}"))?;
                } else {
                    ws.write_string(r_idx, (ci + 2) as u16, &text).map_err(|e| format!("{e}"))?;
                }
            }
            r_idx += 1;
        }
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
        "-".repeat(120),
    ];

    for row in &out.rows {
        if filter != "ALL" && !filter.is_empty() && row.status != filter {
            continue;
        }
        let preview_cols: Vec<String> = out
            .columns
            .iter()
            .map(|c| {
                let sv = row.cells.get(c).and_then(|v| v.get("sourceValue")).map(norm_scalar).unwrap_or_default();
                let tv = row.cells.get(c).and_then(|v| v.get("targetValue")).map(norm_scalar).unwrap_or_default();
                if row.status == "DIFFERENT" && sv != tv {
                    format!("{c}={sv}->{tv}")
                } else if row.status == "TARGET_ONLY" {
                    format!("{c}={tv}")
                } else {
                    format!("{c}={sv}")
                }
            })
            .collect();
        lines.push(format!("[{}] {} | {}", row.status, row.row_key, preview_cols.join(", ")));
    }

    build_multipage_landscape_pdf(&lines)
}

fn build_multipage_landscape_pdf(lines: &[String]) -> Vec<u8> {
    let lines_per_page = 36usize;
    let chunks: Vec<&[String]> = if lines.is_empty() {
        vec![&[]]
    } else {
        lines.chunks(lines_per_page).collect()
    };

    let mut pdf = Vec::new();
    let mut offsets: Vec<usize> = Vec::new();
    pdf.extend_from_slice(b"%PDF-1.4\n");

    let page_count = chunks.len();
    let font_obj_id = 3 + page_count * 2;
    let mut page_ids = Vec::with_capacity(page_count);
    for i in 0..page_count {
        page_ids.push(format!("{} 0 R", 3 + i * 2));
    }

    let obj1 = "1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n".to_string();
    let obj2 = format!("2 0 obj\n<< /Type /Pages /Kids [{}] /Count {} >>\nendobj\n", page_ids.join(" "), page_count);
    offsets.push(pdf.len());
    pdf.extend_from_slice(obj1.as_bytes());
    offsets.push(pdf.len());
    pdf.extend_from_slice(obj2.as_bytes());

    for (i, chunk) in chunks.iter().enumerate() {
        let page_id = 3 + i * 2;
        let content_id = page_id + 1;
        let mut content = String::from("BT\n/F1 8 Tf\n30 565 Td\n14 TL\n");
        for line in *chunk {
            let escaped = line.replace('\\', "\\\\").replace('(', "\\(").replace(')', "\\)");
            let ascii: String = escaped.chars().take(150).map(|c| if c.is_ascii() { c } else { '?' }).collect();
            content.push_str(&format!("({ascii}) Tj T*\n"));
        }
        content.push_str("ET\n");

        let page_obj = format!(
            "{page_id} 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 842 595] /Contents {content_id} 0 R /Resources << /Font << /F1 {font_obj_id} 0 R >> >> >>\nendobj\n"
        );
        let content_obj = format!(
            "{content_id} 0 obj\n<< /Length {} >>\nstream\n{}endstream\nendobj\n",
            content.len(),
            content
        );
        offsets.push(pdf.len());
        pdf.extend_from_slice(page_obj.as_bytes());
        offsets.push(pdf.len());
        pdf.extend_from_slice(content_obj.as_bytes());
    }

    let font_obj = format!("{font_obj_id} 0 obj\n<< /Type /Font /Subtype /Type1 /BaseFont /Courier >>\nendobj\n");
    offsets.push(pdf.len());
    pdf.extend_from_slice(font_obj.as_bytes());

    let xref_pos = pdf.len();
    pdf.extend_from_slice(format!("xref\n0 {}\n0000000000 65535 f \n", offsets.len() + 1).as_bytes());
    for off in &offsets {
        pdf.extend_from_slice(format!("{off:010} 00000 n \n").as_bytes());
    }
    pdf.extend_from_slice(
        format!(
            "trailer\n<< /Size {} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n",
            offsets.len() + 1
        )
        .as_bytes(),
    );
    pdf
}

fn quote_col(db_type: &str, col: &str) -> String {
    match db_drivers::normalized_driver(db_type).as_str() {
        "mysql" | "mariadb" | "clickhouse" => format!("`{}`", col.replace('`', "``")),
        "sqlserver" => format!("[{}]", col.replace(']', "]]")),
        _ => format!("\"{}\"", col.replace('"', "\"\"")),
    }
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
                let cols_str = out
                    .columns
                    .iter()
                    .map(|c| quote_col(&tgt_spec.db_type, c))
                    .collect::<Vec<_>>()
                    .join(", ");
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
                        format!("{} = {}", quote_col(&tgt_spec.db_type, c), db_drivers::value_to_sql_literal(sv))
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
                        format!("{} = {}", quote_col(&tgt_spec.db_type, pk), db_drivers::value_to_sql_literal(sv))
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
                        format!("{} = {}", quote_col(&tgt_spec.db_type, pk), db_drivers::value_to_sql_literal(tv))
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
