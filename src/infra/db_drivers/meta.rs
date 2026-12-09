use futures_util::TryStreamExt;
use serde_json::{json, Value};
use sqlx::Row;
use super::{clickhouse::*, query::execute_query_rows, spec::*};
use crate::infra::ssh_tunnel::SshTunnelManager;

pub async fn test_connection(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
) -> Result<String, String> {
    match normalized_driver(&spec.db_type).as_str() {
        "postgresql" => {
            let pool = connect_pg(spec, ssh_mgr).await?;
            let ver = sqlx::query_scalar::<_, String>("SELECT version()")
                .fetch_one(&pool)
                .await
                .map_err(|e| format!("{e}"))?;
            let short = ver.split(',').next().unwrap_or("PostgreSQL");
            Ok(format!("Connected to {short}"))
        }
        "mysql" | "mariadb" => {
            let pool = connect_mysql(spec, ssh_mgr).await?;
            let ver = sqlx::query_scalar::<_, String>("SELECT VERSION()")
                .fetch_one(&pool)
                .await
                .map_err(|e| format!("{e}"))?;
            Ok(format!("Connected to MySQL/MariaDB {ver}"))
        }
        "clickhouse" => {
            let val = clickhouse_query_json(spec, ssh_mgr, "SELECT version() AS ver").await?;
            let ver = val["data"][0]["ver"].as_str().unwrap_or("ClickHouse");
            Ok(format!("Connected to ClickHouse {ver}"))
        }
        "sqlserver" => {
            let mut client = connect_mssql(spec, ssh_mgr).await?;
            let stream = client
                .query("SELECT @@VERSION AS ver", &[])
                .await
                .map_err(|e| format!("{e}"))?;
            let row = stream.into_row().await.map_err(|e| format!("{e}"))?;
            let ver = row
                .and_then(|r| r.get::<&str, _>(0).map(|s| s.lines().next().unwrap_or("SQL Server").to_string()))
                .unwrap_or_else(|| "SQL Server".to_string());
            Ok(format!("Connected to {ver}"))
        }
        other => Err(format!("Driver '{other}' tidak dikenali.")),
    }
}

pub async fn list_schemas(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
) -> Result<Vec<String>, String> {
    match normalized_driver(&spec.db_type).as_str() {
        "postgresql" => {
            let pool = connect_pg(spec, ssh_mgr).await?;
            sqlx::query_scalar::<_, String>(
                "SELECT schema_name FROM information_schema.schemata WHERE schema_name NOT LIKE 'pg_%' AND schema_name <> 'information_schema' ORDER BY schema_name",
            )
            .fetch_all(&pool)
            .await
            .map_err(|e| format!("{e}"))
        }
        "mysql" | "mariadb" => {
            let pool = connect_mysql(spec, ssh_mgr).await?;
            sqlx::query_scalar::<_, String>(
                "SELECT schema_name FROM information_schema.schemata WHERE schema_name NOT IN ('information_schema','mysql','performance_schema','sys') ORDER BY schema_name",
            )
            .fetch_all(&pool)
            .await
            .map_err(|e| format!("{e}"))
        }
        "clickhouse" => {
            let val = clickhouse_query_json(
                spec,
                ssh_mgr,
                "SELECT name FROM system.databases WHERE name NOT IN ('system','INFORMATION_SCHEMA','information_schema') ORDER BY name",
            )
            .await?;
            let mut out = Vec::new();
            if let Some(arr) = val["data"].as_array() {
                for row in arr {
                    if let Some(n) = row["name"].as_str() {
                        out.push(n.to_string());
                    }
                }
            }
            Ok(out)
        }
        "sqlserver" => {
            let mut client = connect_mssql(spec, ssh_mgr).await?;
            let mut stream = client
                .query(
                    "SELECT name FROM sys.schemas WHERE name NOT IN ('sys','INFORMATION_SCHEMA','guest') ORDER BY name",
                    &[],
                )
                .await
                .map_err(|e| format!("{e}"))?
                .into_row_stream();
            let mut out = Vec::new();
            while let Some(row) = stream.try_next().await.map_err(|e| format!("{e}"))? {
                if let Some(n) = row.get::<&str, _>(0) {
                    out.push(n.to_string());
                }
            }
            Ok(out)
        }
        other => Err(format!("Driver '{other}' tidak dikenali.")),
    }
}

pub async fn list_tables(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    schema: &str,
) -> Result<Vec<Value>, String> {
    let eff_schema = if schema.trim().is_empty() || schema.eq_ignore_ascii_case("null") {
        default_schema(spec)
    } else {
        schema.trim().to_string()
    };

    match normalized_driver(&spec.db_type).as_str() {
        "postgresql" => {
            let pool = connect_pg(spec, ssh_mgr).await?;
            let rows = sqlx::query(
                r#"
                SELECT table_name, table_type FROM (
                    SELECT table_name,
                           CASE WHEN table_type = 'BASE TABLE' THEN 'TABLE' ELSE table_type END AS table_type
                    FROM information_schema.tables
                    WHERE table_schema = $1
                      AND table_type IN ('BASE TABLE', 'VIEW')
                      AND LOWER(table_name) NOT LIKE 'excel_import_%'
                    UNION ALL
                    SELECT matviewname AS table_name, 'MATERIALIZED VIEW' AS table_type
                    FROM pg_matviews
                    WHERE schemaname = $1
                      AND LOWER(matviewname) NOT LIKE 'excel_import_%'
                ) t
                ORDER BY table_name
                "#,
            )
            .bind(&eff_schema)
            .fetch_all(&pool)
            .await
            .map_err(|e| format!("{e}"))?;
            Ok(rows
                .into_iter()
                .map(|r| {
                    let ttype = r.try_get::<String, _>("table_type").unwrap_or_else(|_| "TABLE".into());
                    let is_sys = ttype.starts_with("SYSTEM");
                    let mut obj = json!({
                        "name": r.try_get::<String, _>("table_name").unwrap_or_default(),
                        "type": ttype
                    });
                    if is_sys {
                        obj["isSystem"] = json!(true);
                    }
                    obj
                })
                .collect())
        }
        "mysql" | "mariadb" => {
            let pool = connect_mysql(spec, ssh_mgr).await?;
            let rows = sqlx::query(
                "SELECT table_name, CASE WHEN table_type = 'BASE TABLE' THEN 'TABLE' ELSE table_type END AS table_type FROM information_schema.tables WHERE table_schema = ? AND table_type IN ('BASE TABLE', 'VIEW', 'SYSTEM VIEW') AND LOWER(table_name) NOT LIKE 'excel_import_%' ORDER BY table_name",
            )
            .bind(&eff_schema)
            .fetch_all(&pool)
            .await
            .map_err(|e| format!("{e}"))?;
            Ok(rows
                .into_iter()
                .map(|r| {
                    let ttype = r.try_get::<String, _>("table_type").unwrap_or_else(|_| "TABLE".into());
                    let is_sys = ttype.starts_with("SYSTEM");
                    let mut obj = json!({
                        "name": r.try_get::<String, _>("table_name").unwrap_or_default(),
                        "type": ttype
                    });
                    if is_sys {
                        obj["isSystem"] = json!(true);
                    }
                    obj
                })
                .collect())
        }
        "clickhouse" => {
            let safe_schema = eff_schema.replace('\'', "''");
            let sql = format!(
                "SELECT name, engine FROM system.tables WHERE database = '{safe_schema}' AND lower(name) NOT LIKE 'excel_import_%' ORDER BY name"
            );
            let val = clickhouse_query_json(spec, ssh_mgr, &sql).await?;
            let mut out = Vec::new();
            if let Some(arr) = val["data"].as_array() {
                for r in arr {
                    let engine = r["engine"].as_str().unwrap_or("");
                    let elow = engine.to_ascii_lowercase();
                    let (ttype, is_sys) = if elow.contains("materializedview") {
                        ("MATERIALIZED VIEW", false)
                    } else if elow.contains("view") {
                        ("VIEW", false)
                    } else if elow.contains("system") {
                        ("SYSTEM TABLE", true)
                    } else {
                        ("TABLE", false)
                    };
                    let mut obj = json!({
                        "name": r["name"].as_str().unwrap_or_default(),
                        "type": ttype
                    });
                    if is_sys {
                        obj["isSystem"] = json!(true);
                    }
                    out.push(obj);
                }
            }
            Ok(out)
        }
        "sqlserver" => {
            let mut client = connect_mssql(spec, ssh_mgr).await?;
            let mut stream = client
                .query(
                    "SELECT TABLE_NAME, CASE WHEN TABLE_TYPE = 'BASE TABLE' THEN 'TABLE' ELSE TABLE_TYPE END AS TABLE_TYPE FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = @P1 AND TABLE_TYPE IN ('BASE TABLE', 'VIEW') AND LOWER(TABLE_NAME) NOT LIKE 'excel_import_%' ORDER BY TABLE_NAME",
                    &[&eff_schema.as_str()],
                )
                .await
                .map_err(|e| format!("{e}"))?
                .into_row_stream();
            let mut out = Vec::new();
            while let Some(row) = stream.try_next().await.map_err(|e| format!("{e}"))? {
                let ttype = row.get::<&str, _>(1).unwrap_or("TABLE");
                let mut obj = json!({
                    "name": row.get::<&str, _>(0).unwrap_or_default(),
                    "type": ttype
                });
                if ttype.starts_with("SYSTEM") {
                    obj["isSystem"] = json!(true);
                }
                out.push(obj);
            }
            Ok(out)
        }
        other => Err(format!("Driver '{other}' tidak dikenali.")),
    }
}

pub async fn list_views(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    schema: &str,
) -> Result<Vec<Value>, String> {
    let eff_schema = if schema.trim().is_empty() || schema.eq_ignore_ascii_case("null") {
        default_schema(spec)
    } else {
        schema.trim().to_string()
    };

    match normalized_driver(&spec.db_type).as_str() {
        "postgresql" => {
            let pool = connect_pg(spec, ssh_mgr).await?;
            let rows = sqlx::query(
                r#"
                SELECT table_name AS name, 'VIEW' AS vtype FROM information_schema.views WHERE table_schema = $1
                UNION ALL
                SELECT matviewname AS name, 'MATERIALIZED VIEW' AS vtype FROM pg_matviews WHERE schemaname = $1
                ORDER BY 1
                "#,
            )
            .bind(&eff_schema)
            .fetch_all(&pool)
            .await
            .map_err(|e| format!("{e}"))?;
            Ok(rows
                .into_iter()
                .map(|r| {
                    json!({
                        "name": r.try_get::<String, _>("name").unwrap_or_default(),
                        "type": r.try_get::<String, _>("vtype").unwrap_or_default(),
                        "isSystem": false
                    })
                })
                .collect())
        }
        "mysql" | "mariadb" => {
            let pool = connect_mysql(spec, ssh_mgr).await?;
            let rows = sqlx::query(
                "SELECT table_name FROM information_schema.views WHERE table_schema = ? ORDER BY table_name",
            )
            .bind(&eff_schema)
            .fetch_all(&pool)
            .await
            .map_err(|e| format!("{e}"))?;
            Ok(rows
                .into_iter()
                .map(|r| {
                    json!({
                        "name": r.try_get::<String, _>("table_name").unwrap_or_default(),
                        "type": "VIEW",
                        "isSystem": false
                    })
                })
                .collect())
        }
        "clickhouse" => {
            let safe_schema = eff_schema.replace('\'', "");
            let sql = format!(
                "SELECT name, engine FROM system.tables WHERE database = '{safe_schema}' AND engine LIKE '%View%' ORDER BY name"
            );
            let val = clickhouse_query_json(spec, ssh_mgr, &sql).await?;
            let mut out = Vec::new();
            if let Some(arr) = val["data"].as_array() {
                for r in arr {
                    out.push(json!({
                        "name": r["name"].as_str().unwrap_or_default(),
                        "type": r["engine"].as_str().unwrap_or("VIEW"),
                        "isSystem": false
                    }));
                }
            }
            Ok(out)
        }
        "sqlserver" => {
            let mut client = connect_mssql(spec, ssh_mgr).await?;
            let mut stream = client
                .query(
                    "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.VIEWS WHERE TABLE_SCHEMA = @P1 ORDER BY TABLE_NAME",
                    &[&eff_schema.as_str()],
                )
                .await
                .map_err(|e| format!("{e}"))?
                .into_row_stream();
            let mut out = Vec::new();
            while let Some(row) = stream.try_next().await.map_err(|e| format!("{e}"))? {
                out.push(json!({
                    "name": row.get::<&str, _>(0).unwrap_or_default(),
                    "type": "VIEW",
                    "isSystem": false
                }));
            }
            Ok(out)
        }
        other => Err(format!("Driver '{other}' tidak dikenali.")),
    }
}

pub async fn list_columns(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    schema: &str,
    table: &str,
) -> Result<Vec<Value>, String> {
    let (eff_schema, eff_table) = split_schema_table(spec, schema, table);
    let detailed = get_table_columns_detailed(spec, ssh_mgr, &eff_schema, &eff_table).await?;
    Ok(detailed
        .into_iter()
        .map(|c| {
            json!({
                "name": c.name,
                "type": c.data_type,
                "size": c.column_size,
                "nullable": c.nullable,
                "defaultValue": Value::Null,
                "isPk": c.is_pk,
                "primaryKey": c.is_pk,
                "isFk": false
            })
        })
        .collect())
}

pub async fn get_table_columns_detailed(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    schema: &str,
    table: &str,
) -> Result<Vec<ColumnDetailedInfo>, String> {
    let (eff_schema, eff_table) = split_schema_table(spec, schema, table);
    let pks = get_primary_keys(spec, ssh_mgr, &eff_schema, &eff_table)
        .await
        .unwrap_or_default();

    match normalized_driver(&spec.db_type).as_str() {
        "postgresql" => {
            let pool = connect_pg(spec, ssh_mgr).await?;
            let rows = sqlx::query(
                r#"
                SELECT column_name, data_type, is_nullable,
                       COALESCE(character_maximum_length::bigint, numeric_precision::bigint) AS col_size
                FROM information_schema.columns
                WHERE table_schema = $1 AND table_name = $2
                ORDER BY ordinal_position
                "#,
            )
            .bind(&eff_schema)
            .bind(&eff_table)
            .fetch_all(&pool)
            .await
            .map_err(|e| format!("{e}"))?;

            Ok(rows
                .into_iter()
                .map(|r| {
                    let cname = r.try_get::<String, _>("column_name").unwrap_or_default();
                    let nullable = r
                        .try_get::<String, _>("is_nullable")
                        .unwrap_or_default()
                        .eq_ignore_ascii_case("YES");
                    ColumnDetailedInfo {
                        is_pk: pks.iter().any(|p| p.eq_ignore_ascii_case(&cname)),
                        name: cname,
                        data_type: r.try_get::<String, _>("data_type").unwrap_or_default(),
                        nullable,
                        column_size: r.try_get::<Option<i64>, _>("col_size").ok().flatten(),
                    }
                })
                .collect())
        }
        "mysql" | "mariadb" => {
            let pool = connect_mysql(spec, ssh_mgr).await?;
            let rows = sqlx::query(
                r#"
                SELECT column_name, data_type, is_nullable,
                       CAST(COALESCE(character_maximum_length, numeric_precision) AS SIGNED) AS col_size
                FROM information_schema.columns
                WHERE table_schema = ? AND table_name = ?
                ORDER BY ordinal_position
                "#,
            )
            .bind(&eff_schema)
            .bind(&eff_table)
            .fetch_all(&pool)
            .await
            .map_err(|e| format!("{e}"))?;

            Ok(rows
                .into_iter()
                .map(|r| {
                    let cname = r.try_get::<String, _>("column_name").unwrap_or_default();
                    let nullable = r
                        .try_get::<String, _>("is_nullable")
                        .unwrap_or_default()
                        .eq_ignore_ascii_case("YES");
                    ColumnDetailedInfo {
                        is_pk: pks.iter().any(|p| p.eq_ignore_ascii_case(&cname)),
                        name: cname,
                        data_type: r.try_get::<String, _>("data_type").unwrap_or_default(),
                        nullable,
                        column_size: r.try_get::<Option<i64>, _>("col_size").ok().flatten(),
                    }
                })
                .collect())
        }
        "clickhouse" => {
            let safe_schema = eff_schema.replace('\'', "");
            let safe_table = eff_table.replace('\'', "");
            let sql = format!(
                "SELECT name, type, is_in_primary_key FROM system.columns WHERE database = '{safe_schema}' AND table = '{safe_table}' ORDER BY position"
            );
            let val = clickhouse_query_json(spec, ssh_mgr, &sql).await?;
            let mut out = Vec::new();
            if let Some(arr) = val["data"].as_array() {
                for r in arr {
                    let dtype = r["type"].as_str().unwrap_or_default();
                    let cname = r["name"].as_str().unwrap_or_default().to_string();
                    let is_pk = r["is_in_primary_key"].as_u64().unwrap_or(0) == 1
                        || pks.iter().any(|p| p.eq_ignore_ascii_case(&cname));
                    out.push(ColumnDetailedInfo {
                        name: cname,
                        data_type: dtype.to_string(),
                        nullable: dtype.starts_with("Nullable("),
                        column_size: None,
                        is_pk,
                    });
                }
            }
            Ok(out)
        }
        "sqlserver" => {
            let mut client = connect_mssql(spec, ssh_mgr).await?;
            let mut stream = client
                .query(
                    "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, CAST(COALESCE(CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION) AS BIGINT) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = @P1 AND TABLE_NAME = @P2 ORDER BY ORDINAL_POSITION",
                    &[&eff_schema.as_str(), &eff_table.as_str()],
                )
                .await
                .map_err(|e| format!("{e}"))?
                .into_row_stream();
            let mut out = Vec::new();
            while let Some(row) = stream.try_next().await.map_err(|e| format!("{e}"))? {
                let cname = row.get::<&str, _>(0).unwrap_or_default().to_string();
                let nullable = row.get::<&str, _>(2).unwrap_or("YES").eq_ignore_ascii_case("YES");
                out.push(ColumnDetailedInfo {
                    is_pk: pks.iter().any(|p| p.eq_ignore_ascii_case(&cname)),
                    name: cname,
                    data_type: row.get::<&str, _>(1).unwrap_or_default().to_string(),
                    nullable,
                    column_size: row.get::<i64, _>(3),
                });
            }
            Ok(out)
        }
        other => Err(format!("Driver '{other}' tidak dikenali.")),
    }
}

pub async fn get_primary_keys(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    schema: &str,
    table: &str,
) -> Result<Vec<String>, String> {
    let (eff_schema, eff_table) = split_schema_table(spec, schema, table);
    match normalized_driver(&spec.db_type).as_str() {
        "postgresql" => {
            let pool = connect_pg(spec, ssh_mgr).await?;
            sqlx::query_scalar::<_, String>(
                r#"
                SELECT kcu.column_name
                FROM information_schema.table_constraints tc
                JOIN information_schema.key_column_usage kcu
                  ON tc.constraint_name = kcu.constraint_name
                 AND tc.table_schema = kcu.table_schema
                WHERE tc.constraint_type = 'PRIMARY KEY'
                  AND tc.table_schema = $1
                  AND tc.table_name = $2
                ORDER BY kcu.ordinal_position
                "#,
            )
            .bind(&eff_schema)
            .bind(&eff_table)
            .fetch_all(&pool)
            .await
            .map_err(|e| format!("{e}"))
        }
        "mysql" | "mariadb" => {
            let pool = connect_mysql(spec, ssh_mgr).await?;
            sqlx::query_scalar::<_, String>(
                r#"
                SELECT kcu.column_name
                FROM information_schema.table_constraints tc
                JOIN information_schema.key_column_usage kcu
                  ON tc.constraint_name = kcu.constraint_name
                 AND tc.table_schema = kcu.table_schema
                 AND tc.table_name = kcu.table_name
                WHERE tc.constraint_type = 'PRIMARY KEY'
                  AND tc.table_schema = ?
                  AND tc.table_name = ?
                ORDER BY kcu.ordinal_position
                "#,
            )
            .bind(&eff_schema)
            .bind(&eff_table)
            .fetch_all(&pool)
            .await
            .map_err(|e| format!("{e}"))
        }
        "clickhouse" => {
            let safe_s = eff_schema.replace('\'', "");
            let safe_t = eff_table.replace('\'', "");
            let sql = format!(
                "SELECT name FROM system.columns WHERE database = '{safe_s}' AND table = '{safe_t}' AND is_in_primary_key = 1 ORDER BY position"
            );
            let val = clickhouse_query_json(spec, ssh_mgr, &sql).await?;
            let mut out = Vec::new();
            if let Some(arr) = val["data"].as_array() {
                for r in arr {
                    if let Some(n) = r["name"].as_str() {
                        out.push(n.to_string());
                    }
                }
            }
            Ok(out)
        }
        "sqlserver" => {
            let mut client = connect_mssql(spec, ssh_mgr).await?;
            let mut stream = client
                .query(
                    r#"
                    SELECT kcu.COLUMN_NAME
                    FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc
                    JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu
                      ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
                     AND tc.TABLE_SCHEMA = kcu.TABLE_SCHEMA
                    WHERE tc.CONSTRAINT_TYPE = 'PRIMARY KEY'
                      AND tc.TABLE_SCHEMA = @P1
                      AND tc.TABLE_NAME = @P2
                    ORDER BY kcu.ORDINAL_POSITION
                    "#,
                    &[&eff_schema.as_str(), &eff_table.as_str()],
                )
                .await
                .map_err(|e| format!("{e}"))?
                .into_row_stream();
            let mut out = Vec::new();
            while let Some(row) = stream.try_next().await.map_err(|e| format!("{e}"))? {
                if let Some(c) = row.get::<&str, _>(0) {
                    out.push(c.to_string());
                }
            }
            Ok(out)
        }
        _ => Ok(Vec::new()),
    }
}

pub async fn list_indexes(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    schema: &str,
    table: &str,
) -> Result<Vec<Value>, String> {
    let (eff_schema, eff_table) = split_schema_table(spec, schema, table);
    match normalized_driver(&spec.db_type).as_str() {
        "postgresql" => {
            let pool = connect_pg(spec, ssh_mgr).await?;
            let rows = sqlx::query(
                r#"
                SELECT i.relname AS index_name, a.attname AS column_name, NOT ix.indisunique AS non_unique
                FROM pg_class t
                JOIN pg_namespace ns ON ns.oid = t.relnamespace
                JOIN pg_index ix ON t.oid = ix.indrelid
                JOIN pg_class i ON i.oid = ix.indexrelid
                JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = ANY(ix.indkey)
                WHERE ns.nspname = $1 AND t.relname = $2
                ORDER BY i.relname
                "#,
            )
            .bind(&eff_schema)
            .bind(&eff_table)
            .fetch_all(&pool)
            .await
            .map_err(|e| format!("{e}"))?;
            Ok(rows
                .into_iter()
                .map(|r| {
                    json!({
                        "name": r.try_get::<String, _>("index_name").unwrap_or_default(),
                        "columnName": r.try_get::<String, _>("column_name").unwrap_or_default(),
                        "nonUnique": r.try_get::<bool, _>("non_unique").unwrap_or(true),
                        "type": 3
                    })
                })
                .collect())
        }
        "mysql" | "mariadb" => {
            let pool = connect_mysql(spec, ssh_mgr).await?;
            let rows = sqlx::query(
                "SELECT index_name, column_name, non_unique FROM information_schema.statistics WHERE table_schema = ? AND table_name = ? ORDER BY index_name, seq_in_index",
            )
            .bind(&eff_schema)
            .bind(&eff_table)
            .fetch_all(&pool)
            .await
            .map_err(|e| format!("{e}"))?;
            Ok(rows
                .into_iter()
                .map(|r| {
                    let nu = r.try_get::<i64, _>("non_unique").unwrap_or(1) != 0;
                    json!({
                        "name": r.try_get::<String, _>("index_name").unwrap_or_default(),
                        "columnName": r.try_get::<String, _>("column_name").unwrap_or_default(),
                        "nonUnique": nu,
                        "type": 3
                    })
                })
                .collect())
        }
        "sqlserver" | "mssql" => {
            let mut client = connect_mssql(spec, ssh_mgr).await?;
            let q = format!(
                "SELECT i.name AS index_name, COL_NAME(ic.object_id, ic.column_id) AS column_name, \
                 CASE WHEN i.is_unique = 1 THEN CAST(0 AS BIT) ELSE CAST(1 AS BIT) END AS non_unique \
                 FROM sys.indexes i \
                 JOIN sys.index_columns ic ON i.object_id = ic.object_id AND i.index_id = ic.index_id \
                 JOIN sys.tables t ON i.object_id = t.object_id \
                 JOIN sys.schemas s ON t.schema_id = s.schema_id \
                 WHERE s.name = '{}' AND t.name = '{}' AND i.name IS NOT NULL",
                eff_schema.replace('\'', "''"),
                eff_table.replace('\'', "''")
            );
            let stream = client.query(&q, &[]).await.map_err(|e| format!("{e}"))?;
            let rows = stream.into_first_result().await.map_err(|e| format!("{e}"))?;
            Ok(rows
                .into_iter()
                .map(|r| {
                    json!({
                        "name": r.get::<&str, _>(0).unwrap_or_default(),
                        "columnName": r.get::<&str, _>(1).unwrap_or_default(),
                        "nonUnique": r.get::<bool, _>(2).unwrap_or(true),
                        "type": "INDEX"
                    })
                })
                .collect())
        }
        _ => Ok(Vec::new()),
    }
}

pub async fn list_foreign_keys(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    schema: &str,
    table: &str,
) -> Result<Vec<Value>, String> {
    let (eff_schema, eff_table) = split_schema_table(spec, schema, table);
    match normalized_driver(&spec.db_type).as_str() {
        "postgresql" => {
            let pool = connect_pg(spec, ssh_mgr).await?;
            let rows = sqlx::query(
                r#"
                SELECT tc.constraint_name AS fk_name,
                       ccu.constraint_name AS pk_name,
                       ccu.table_name AS pk_table,
                       ccu.column_name AS pk_column,
                       kcu.column_name AS fk_column
                FROM information_schema.table_constraints tc
                JOIN information_schema.key_column_usage kcu
                  ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema
                JOIN information_schema.constraint_column_usage ccu
                  ON ccu.constraint_name = tc.constraint_name AND ccu.table_schema = tc.table_schema
                WHERE tc.constraint_type = 'FOREIGN KEY' AND tc.table_schema = $1 AND tc.table_name = $2
                "#,
            )
            .bind(&eff_schema)
            .bind(&eff_table)
            .fetch_all(&pool)
            .await
            .map_err(|e| format!("{e}"))?;
            Ok(rows
                .into_iter()
                .map(|r| {
                    json!({
                        "fkName": r.try_get::<String, _>("fk_name").unwrap_or_default(),
                        "pkName": r.try_get::<String, _>("pk_name").unwrap_or_default(),
                        "pkTable": r.try_get::<String, _>("pk_table").unwrap_or_default(),
                        "pkColumn": r.try_get::<String, _>("pk_column").unwrap_or_default(),
                        "fkColumn": r.try_get::<String, _>("fk_column").unwrap_or_default()
                    })
                })
                .collect())
        }
        "mysql" | "mariadb" => {
            let pool = connect_mysql(spec, ssh_mgr).await?;
            let rows = sqlx::query(
                r#"
                SELECT constraint_name AS fk_name, referenced_table_name AS pk_table,
                       referenced_column_name AS pk_column, column_name AS fk_column
                FROM information_schema.key_column_usage
                WHERE table_schema = ? AND table_name = ? AND referenced_table_name IS NOT NULL
                "#,
            )
            .bind(&eff_schema)
            .bind(&eff_table)
            .fetch_all(&pool)
            .await
            .map_err(|e| format!("{e}"))?;
            Ok(rows
                .into_iter()
                .map(|r| {
                    json!({
                        "fkName": r.try_get::<String, _>("fk_name").unwrap_or_default(),
                        "pkName": "PRIMARY",
                        "pkTable": r.try_get::<String, _>("pk_table").unwrap_or_default(),
                        "pkColumn": r.try_get::<String, _>("pk_column").unwrap_or_default(),
                        "fkColumn": r.try_get::<String, _>("fk_column").unwrap_or_default()
                    })
                })
                .collect())
        }
        "sqlserver" | "mssql" => {
            let mut client = connect_mssql(spec, ssh_mgr).await?;
            let q = format!(
                "SELECT fk.name AS fk_name, OBJECT_NAME(fkc.referenced_object_id) AS pk_table, \
                 COL_NAME(fkc.referenced_object_id, fkc.referenced_column_id) AS pk_column, \
                 COL_NAME(fkc.parent_object_id, fkc.parent_column_id) AS fk_column \
                 FROM sys.foreign_keys fk \
                 JOIN sys.foreign_key_columns fkc ON fk.object_id = fkc.constraint_object_id \
                 JOIN sys.tables t ON fk.parent_object_id = t.object_id \
                 JOIN sys.schemas s ON t.schema_id = s.schema_id \
                 WHERE s.name = '{}' AND t.name = '{}'",
                eff_schema.replace('\'', "''"),
                eff_table.replace('\'', "''")
            );
            let stream = client.query(&q, &[]).await.map_err(|e| format!("{e}"))?;
            let rows = stream.into_first_result().await.map_err(|e| format!("{e}"))?;
            Ok(rows
                .into_iter()
                .map(|r| {
                    json!({
                        "fkName": r.get::<&str, _>(0).unwrap_or_default(),
                        "pkName": "PRIMARY",
                        "pkTable": r.get::<&str, _>(1).unwrap_or_default(),
                        "pkColumn": r.get::<&str, _>(2).unwrap_or_default(),
                        "fkColumn": r.get::<&str, _>(3).unwrap_or_default()
                    })
                })
                .collect())
        }
        _ => Ok(Vec::new()),
    }
}

pub async fn get_table_ddl(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    schema: &str,
    table: &str,
) -> Result<String, String> {
    let (eff_schema, eff_table) = split_schema_table(spec, schema, table);
    let drv = normalized_driver(&spec.db_type);
    if drv == "clickhouse" {
        let q = format!("SHOW CREATE TABLE `{}`.`{}`", eff_schema.replace('`', ""), eff_table.replace('`', ""));
        if let Ok(val) = clickhouse_query_json(spec, ssh_mgr, &q).await {
            if let Some(stmt) = val["data"][0]["statement"].as_str() {
                return Ok(stmt.to_string());
            }
        }
    } else if drv == "mysql" || drv == "mariadb" {
        if let Ok(pool) = connect_mysql(spec, ssh_mgr).await {
            let q = format!("SHOW CREATE TABLE `{}`.`{}`", eff_schema.replace('`', ""), eff_table.replace('`', ""));
            if let Ok(row) = sqlx::query(&q).fetch_one(&pool).await {
                if let Ok(ddl) = row.try_get::<String, _>(1) {
                    return Ok(ddl);
                }
            }
        }
    } else if drv == "postgresql" {
        if let Ok(pool) = connect_pg(spec, ssh_mgr).await {
            let rel = format!("\"{}\".\"{}\"", eff_schema.replace('"', ""), eff_table.replace('"', ""));
            if let Ok(Some(rk)) = sqlx::query_scalar::<_, String>(
                "SELECT c.relkind::text FROM pg_class c JOIN pg_namespace n ON c.relnamespace = n.oid WHERE n.nspname = $1 AND c.relname = $2 LIMIT 1",
            )
            .bind(&eff_schema)
            .bind(&eff_table)
            .fetch_optional(&pool)
            .await
            {
                if rk == "v" || rk == "m" {
                    if let Ok(vdef) = sqlx::query_scalar::<_, String>(&format!("SELECT pg_get_viewdef('{rel}'::regclass, true)"))
                        .fetch_one(&pool)
                        .await
                    {
                        let kind = if rk == "m" { "MATERIALIZED VIEW" } else { "VIEW" };
                        return Ok(format!("CREATE OR REPLACE {kind} {eff_schema}.{eff_table} AS\n{vdef};"));
                    }
                }
            }
        }
    }
    let cols = get_table_columns_detailed(spec, ssh_mgr, &eff_schema, &eff_table).await?;
    let pks = get_primary_keys(spec, ssh_mgr, &eff_schema, &eff_table).await.unwrap_or_default();
    let mut lines = Vec::new();
    for c in &cols {
        let null_str = if c.nullable { "NULL" } else { "NOT NULL" };
        lines.push(format!("    {} {} {}", c.name, c.data_type, null_str));
    }
    if !pks.is_empty() {
        lines.push(format!("    PRIMARY KEY ({})", pks.join(", ")));
    }
    Ok(format!("CREATE TABLE {eff_schema}.{eff_table} (\n{}\n);", lines.join(",\n")))
}

pub async fn get_table_stats(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    schema: &str,
    table: &str,
) -> Result<Vec<Value>, String> {
    let (eff_schema, eff_table) = split_schema_table(spec, schema, table);
    let qname = format_qualified_table(spec, &eff_schema, &eff_table);
    let mut stats = Vec::new();

    if let Ok((_, rows)) = execute_query_rows(spec, ssh_mgr, &format!("SELECT COUNT(*) AS cnt FROM {qname}")).await {
        if let Some(r) = rows.first() {
            let cnt = r.values().next().map(json_scalar_to_string).unwrap_or_else(|| "0".to_string());
            stats.push(json!({ "name": "total_rows", "value": cnt }));
        }
    }
    stats.push(json!({ "name": "object_type", "value": "TABLE" }));
    stats.push(json!({ "name": "storage_note", "value": format!("{} ({}.{})", spec.db_type, eff_schema, eff_table) }));

    let drv = normalized_driver(&spec.db_type);
    if drv == "postgresql" {
        if let Ok(pool) = connect_pg(spec, ssh_mgr).await {
            let rel = format!("\"{}\".\"{}\"", eff_schema.replace('"', ""), eff_table.replace('"', ""));
            if let Ok(r) = sqlx::query(&format!(
                "SELECT pg_size_pretty(pg_total_relation_size('{rel}'::regclass)) AS total_sz, \
                 pg_size_pretty(pg_relation_size('{rel}'::regclass)) AS data_sz, \
                 pg_size_pretty(pg_indexes_size('{rel}'::regclass)) AS idx_sz"
            ))
            .fetch_one(&pool)
            .await
            {
                if let Ok(v) = r.try_get::<String, _>("total_sz") {
                    stats.push(json!({ "name": "total_size_on_disk", "value": v }));
                }
                if let Ok(v) = r.try_get::<String, _>("data_sz") { stats.push(json!({ "name": "data_size", "value": v })); }
                if let Ok(v) = r.try_get::<String, _>("idx_sz") { stats.push(json!({ "name": "index_size", "value": v })); }
            }
            if let Ok(Some(st)) = sqlx::query(
                "SELECT n_live_tup::text AS live_rows, n_dead_tup::text AS dead_rows, seq_scan::text AS seq_scans, idx_scan::text AS idx_scans, \
                 COALESCE(last_vacuum::text, '') AS last_vac, COALESCE(last_analyze::text, '') AS last_ana \
                 FROM pg_stat_user_tables WHERE schemaname = $1 AND relname = $2",
            )
            .bind(&eff_schema)
            .bind(&eff_table)
            .fetch_optional(&pool)
            .await
            {
                if let Ok(v) = st.try_get::<String, _>("live_rows") { stats.push(json!({ "name": "live_rows", "value": v })); }
                if let Ok(v) = st.try_get::<String, _>("dead_rows") { stats.push(json!({ "name": "dead_rows_bloat", "value": v })); }
                if let Ok(v) = st.try_get::<String, _>("seq_scans") { stats.push(json!({ "name": "sequential_scans", "value": v })); }
                if let Ok(v) = st.try_get::<String, _>("idx_scans") { stats.push(json!({ "name": "index_scans", "value": v })); }
                if let Ok(v) = st.try_get::<String, _>("last_vac") { if !v.is_empty() { stats.push(json!({ "name": "last_vacuum", "value": v })); } }
                if let Ok(v) = st.try_get::<String, _>("last_ana") { if !v.is_empty() { stats.push(json!({ "name": "last_analyze", "value": v })); } }
            }
        }
    } else if drv == "mysql" || drv == "mariadb" {
        if let Ok(pool) = connect_mysql(spec, ssh_mgr).await {
            if let Ok(Some(r)) = sqlx::query(
                "SELECT ENGINE, TABLE_ROWS, ROUND((DATA_LENGTH + INDEX_LENGTH)/1024/1024, 2) AS total_mb, \
                 ROUND(DATA_LENGTH/1024/1024, 2) AS data_mb, ROUND(INDEX_LENGTH/1024/1024, 2) AS idx_mb \
                 FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
            )
            .bind(&eff_schema)
            .bind(&eff_table)
            .fetch_optional(&pool)
            .await
            {
                if let Ok(v) = r.try_get::<Option<String>, _>("ENGINE") { if let Some(s) = v { stats.push(json!({ "name": "engine", "value": s })); } }
                if let Ok(v) = r.try_get::<Option<i64>, _>("total_mb") { if let Some(n) = v { stats.push(json!({ "name": "total_size", "value": format!("{n} MB") })); } }
                if let Ok(v) = r.try_get::<Option<i64>, _>("data_mb") { if let Some(n) = v { stats.push(json!({ "name": "data_size", "value": format!("{n} MB") })); } }
                if let Ok(v) = r.try_get::<Option<i64>, _>("idx_mb") { if let Some(n) = v { stats.push(json!({ "name": "index_size", "value": format!("{n} MB") })); } }
            }
        }
    }
    Ok(stats)
}

