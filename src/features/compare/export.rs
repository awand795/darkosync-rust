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
        ws.write_string_with_format(0, 0, "Status", &header_fmt).map_err(|e| format!("{e}"))?;
        ws.write_string_with_format(0, 1, "RowKey", &header_fmt).map_err(|e| format!("{e}"))?;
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
                ws.write_string_with_format(r_idx, 0, &row.status, fmt).map_err(|e| format!("{e}"))?;
                ws.write_string_with_format(r_idx, 1, &row.row_key, fmt).map_err(|e| format!("{e}"))?;
            } else {
                ws.write_string(r_idx, 0, &row.status).map_err(|e| format!("{e}"))?;
                ws.write_string(r_idx, 1, &row.row_key).map_err(|e| format!("{e}"))?;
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
    let display_cols: Vec<String> = {
        let mut c = vec!["Status".to_string(), "RowKey".to_string()];
        c.extend(out.columns.iter().take(10).cloned());
        c
    };

    let mut table_rows: Vec<(String, Vec<String>)> = Vec::new();
    for row in &out.rows {
        if filter != "ALL" && !filter.is_empty() && row.status != filter {
            continue;
        }
        let mut vals = vec![row.status.clone(), row.row_key.clone()];
        for col in out.columns.iter().take(10) {
            let sv = row.cells.get(col).and_then(|v| v.get("sourceValue")).map(norm_scalar).unwrap_or_default();
            let tv = row.cells.get(col).and_then(|v| v.get("targetValue")).map(norm_scalar).unwrap_or_default();
            let cell_txt = if row.status == "DIFFERENT" && sv != tv {
                format!("{sv} -> {tv}")
            } else if row.status == "TARGET_ONLY" {
                tv
            } else {
                sv
            };
            vals.push(cell_txt);
        }
        table_rows.push((row.status.clone(), vals));
    }

    let summary_line = format!(
        "Filter: {}   |   Source: {}   |   Target: {}   |   Match: {}   |   Different: {}   |   Source Only: {}   |   Target Only: {}",
        if filter.is_empty() { "ALL" } else { &filter },
        out.total_source_rows,
        out.total_target_rows,
        out.match_count,
        out.different_count,
        out.source_only_count,
        out.target_only_count
    );

    build_styled_table_landscape_pdf("DarkoSync Data Comparison Report", &summary_line, &display_cols, &table_rows)
}

fn pdf_escape(s: &str, max_chars: usize) -> String {
    s.chars()
        .take(max_chars)
        .map(|c| if c.is_ascii() && !c.is_control() { c } else { ' ' })
        .collect::<String>()
        .replace('\\', "\\\\")
        .replace('(', "\\(")
        .replace(')', "\\)")
}

fn build_styled_table_landscape_pdf(
    title: &str,
    summary_line: &str,
    headers: &[String],
    rows: &[(String, Vec<String>)],
) -> Vec<u8> {
    let page_w = 842.0f64;
    let margin_x = 24.0f64;
    let table_w = page_w - 2.0 * margin_x;
    let col_count = headers.len().max(1);
    let col_w = table_w / (col_count as f64);
    let max_cell_chars = ((col_w - 6.0) / 4.3).max(8.0) as usize;
    let row_h = 16.0f64;
    let header_h = 19.0f64;
    let rows_per_page = 27usize;

    let chunks: Vec<&[(String, Vec<String>)]> = if rows.is_empty() {
        vec![&[]]
    } else {
        rows.chunks(rows_per_page).collect()
    };

    let mut pdf = Vec::new();
    let mut offsets: Vec<usize> = Vec::new();
    pdf.extend_from_slice(b"%PDF-1.4\n");

    let page_count = chunks.len();
    let font_regular_id = 3 + page_count * 2;
    let font_bold_id = font_regular_id + 1;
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

    for (page_idx, chunk) in chunks.iter().enumerate() {
        let page_id = 3 + page_idx * 2;
        let content_id = page_id + 1;
        let mut c = String::new();

        // Title banner
        c.push_str(&format!("0.118 0.161 0.231 rg\n{margin_x:.1} 546.0 {table_w:.1} 28.0 re f\n"));
        c.push_str(&format!(
            "1 1 1 rg\nBT\n/F2 12 Tf\n{:.1} 556.0 Td\n({}) Tj\nET\n",
            margin_x + 8.0,
            pdf_escape(title, 90)
        ));

        // Summary box
        c.push_str(&format!("0.945 0.961 0.976 rg\n{margin_x:.1} 524.0 {table_w:.1} 19.0 re f\n"));
        c.push_str(&format!("0.796 0.835 0.882 RG\n0.5 w\n{margin_x:.1} 524.0 {table_w:.1} 19.0 re S\n"));
        c.push_str(&format!(
            "0.118 0.161 0.231 rg\nBT\n/F1 8 Tf\n{:.1} 530.5 Td\n({}) Tj\nET\n",
            margin_x + 8.0,
            pdf_escape(summary_line, 145)
        ));

        // Table header row
        let mut y = 500.0f64;
        c.push_str(&format!("0.196 0.255 0.345 rg\n{margin_x:.1} {y:.1} {table_w:.1} {header_h:.1} re f\n"));
        c.push_str("0.796 0.835 0.882 RG\n0.4 w\n");
        for (ci, h) in headers.iter().enumerate() {
            let x = margin_x + (ci as f64) * col_w;
            c.push_str(&format!("{x:.1} {y:.1} {col_w:.1} {header_h:.1} re S\n"));
            c.push_str(&format!(
                "1 1 1 rg\nBT\n/F2 7.5 Tf\n{:.1} {:.1} Td\n({}) Tj\nET\n",
                x + 3.0,
                y + 6.0,
                pdf_escape(h, max_cell_chars)
            ));
        }

        // Table data rows
        for (ri, (status, vals)) in chunk.iter().enumerate() {
            y -= row_h;
            let (r_bg, g_bg, b_bg) = match status.as_str() {
                "DIFFERENT" => (0.996, 0.886, 0.886),
                "SOURCE_ONLY" => (0.859, 0.918, 0.996),
                "TARGET_ONLY" => (0.996, 0.953, 0.780),
                _ if ri % 2 == 1 => (0.973, 0.980, 0.988),
                _ => (1.0, 1.0, 1.0),
            };
            c.push_str(&format!("{r_bg:.3} {g_bg:.3} {b_bg:.3} rg\n{margin_x:.1} {y:.1} {table_w:.1} {row_h:.1} re f\n"));
            c.push_str("0.82 0.85 0.89 RG\n0.35 w\n");
            for ci in 0..col_count {
                let x = margin_x + (ci as f64) * col_w;
                let txt = vals.get(ci).map(String::as_str).unwrap_or("");
                c.push_str(&format!("{x:.1} {y:.1} {col_w:.1} {row_h:.1} re S\n"));
                let font_tag = if ci == 0 { "/F2" } else { "/F1" };
                c.push_str(&format!(
                    "0.08 0.11 0.16 rg\nBT\n{font_tag} 7 Tf\n{:.1} {:.1} Td\n({}) Tj\nET\n",
                    x + 3.0,
                    y + 5.0,
                    pdf_escape(txt, max_cell_chars)
                ));
            }
        }

        // Page footer
        let footer = format!("Generated by DarkoSync   |   Page {} of {}", page_idx + 1, page_count);
        c.push_str(&format!(
            "0.4 0.45 0.52 rg\nBT\n/F1 7.5 Tf\n{margin_x:.1} 16.0 Td\n({}) Tj\nET\n",
            pdf_escape(&footer, 100)
        ));

        let page_obj = format!(
            "{page_id} 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 842 595] /Contents {content_id} 0 R /Resources << /Font << /F1 {font_regular_id} 0 R /F2 {font_bold_id} 0 R >> >> >>\nendobj\n"
        );
        let content_obj = format!(
            "{content_id} 0 obj\n<< /Length {} >>\nstream\n{}endstream\nendobj\n",
            c.len(),
            c
        );
        offsets.push(pdf.len());
        pdf.extend_from_slice(page_obj.as_bytes());
        offsets.push(pdf.len());
        pdf.extend_from_slice(content_obj.as_bytes());
    }

    let font1 = format!("{font_regular_id} 0 obj\n<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>\nendobj\n");
    let font2 = format!("{font_bold_id} 0 obj\n<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold >>\nendobj\n");
    offsets.push(pdf.len());
    pdf.extend_from_slice(font1.as_bytes());
    offsets.push(pdf.len());
    pdf.extend_from_slice(font2.as_bytes());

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
