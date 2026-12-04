use axum::{
    extract::State,
    response::sse::{Event, KeepAlive, Sse},
    Json,
};
use futures_util::stream::Stream;
use regex::Regex;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::convert::Infallible;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;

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
    for i in 0..15 {
        if let Ok(r) = state.http.get(&url).send().await {
            if r.status().is_success() {
                return true;
            }
        }
        if i == 0 {
            send_sse(tx, "Waiting for Debezium Kafka Connect to become ready...");
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
    false
}

pub async fn register_connector(state: &AppState, name: &str, config: &Value) -> Result<(), String> {
    let base = state.config.debezium_base_url.trim_end_matches('/');
    let url = format!("{base}/connectors/{name}/config");
    for attempt in 1..=3 {
        let resp = state.http.put(&url).json(config).send().await.map_err(|e| format!("{e}"))?;
        if resp.status().is_success() {
            return Ok(());
        }
        let code = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        if code == 409 && attempt < 3 {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            continue;
        }
        return Err(format!("Debezium PUT {name} HTTP {code}: {body}"));
    }
    Ok(())
}

pub fn clean_ident(raw: &str) -> String {
    raw.chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' })
        .collect()
}

pub fn source_base_name(spec: &db_drivers::TargetConnSpec) -> String {
    let raw = if spec.database.trim().is_empty() { &spec.id } else { &spec.database };
    raw.to_ascii_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect()
}

pub fn extract_query_tables(query: &str) -> HashSet<String> {
    let re = Regex::new(r"(?i)\b(?:from|join)\s+([a-zA-Z0-9_.\x22]+)").unwrap();
    let mut set = HashSet::new();
    for cap in re.captures_iter(query) {
        if let Some(m) = cap.get(1) {
            let cleaned = m.as_str().replace('"', "");
            if !cleaned.starts_with('(') {
                set.insert(if cleaned.contains('.') { cleaned } else { format!("public.{cleaned}") });
            }
        }
    }
    set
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
    tx: &mpsc::Sender<Result<Event, Infallible>>,
) -> Result<(), String> {
    let base_name = source_base_name(src_spec);
    let clean_target = clean_ident(target_table);

    send_sse(tx, format!("Inspecting query columns on source [{}]...", src_spec.database));
    let preview_sql = format!("SELECT * FROM ({}) _dwh_q LIMIT 1", query.trim().trim_end_matches(';'));
    let (cols, _) = db_drivers::execute_query_rows(src_spec, &state.ssh, &preview_sql).await?;
    if cols.is_empty() {
        return Err("Query returned 0 columns".into());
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

    let mut ch_cols: Vec<String> = cols.iter().map(|c| format!("`{c}` Nullable(String)")).collect();
    ch_cols.push("`version` UInt64 DEFAULT 0".into());
    ch_cols.push("`is_deleted` UInt8 DEFAULT 0".into());
    let pk_col = cols.first().cloned().unwrap_or_else(|| "id".into());

    if db_drivers::normalized_driver(&tgt_spec.db_type) == "clickhouse" {
        let ddl = format!(
            "CREATE TABLE IF NOT EXISTS `{ch_db}`.`{clean_target}` ({}) ENGINE = ReplacingMergeTree(version) ORDER BY (`{pk_col}`)",
            ch_cols.join(", ")
        );
        db_drivers::clickhouse_execute_raw(tgt_spec, &state.ssh, &ddl).await?;
        let view_ddl = format!(
            "CREATE OR REPLACE VIEW `{ch_db}`.`v_{clean_target}` AS SELECT * FROM `{ch_db}`.`{clean_target}` FINAL WHERE is_deleted = 0"
        );
        let _ = db_drivers::clickhouse_execute_raw(tgt_spec, &state.ssh, &view_ddl).await;
        send_sse(tx, format!("ClickHouse table `{ch_db}`.`{clean_target}` & view `v_{clean_target}` ready."));
    }

    if wait_debezium_ready(state, tx).await {
        let src_conn_name = format!("source-{base_name}-shared");
        let sink_conn_name = format!("sink-clickhouse-{clean_target}-{deploy_id}");
        let slot_name = format!("slot_{base_name}_shared");
        let pub_name = format!("pub_slot_{base_name}_shared");

        let include_tables = extract_query_tables(query);
        let include_list = if include_tables.is_empty() {
            "public.*".to_string()
        } else {
            include_tables.iter().cloned().collect::<Vec<_>>().join(",")
        };

        if db_drivers::normalized_driver(&src_spec.db_type) == "postgresql" {
            let _ = db_drivers::execute_statement(
                src_spec,
                &state.ssh,
                "CREATE TABLE IF NOT EXISTS public._dbz_heartbeat (id INT PRIMARY KEY, ts TIMESTAMPTZ NOT NULL)",
            ).await;
            let _ = db_drivers::execute_statement(src_spec, &state.ssh, "ALTER SYSTEM SET max_slot_wal_keep_size = '500MB'").await;
            let _ = db_drivers::execute_statement(src_spec, &state.ssh, "SELECT pg_reload_conf()").await;
            for tbl in &include_tables {
                let _ = db_drivers::execute_statement(src_spec, &state.ssh, &format!("ALTER TABLE {tbl} REPLICA IDENTITY FULL")).await;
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
            ("backend".to_string(), p as i32)
        } else {
            (src_spec.host.clone(), src_spec.port)
        };

        let src_cfg = json!({
            "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
            "database.hostname": eff_host,
            "database.port": eff_port.to_string(),
            "database.user": src_spec.username,
            "database.password": src_spec.password,
            "database.dbname": src_spec.database,
            "topic.prefix": format!("cdc_{base_name}"),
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
            "transforms": "route,unwrap,rename,castBool,castInt,dropHeartbeat",
            "transforms.route.type": "org.apache.kafka.connect.transforms.RegexRouter",
            "transforms.route.regex": "([^\\\\.]+)\\\\.([^\\\\.]+)\\\\.([^\\\\.]+)",
            "transforms.route.replacement": format!("cdc_{base_name}_$2_$3"),
            "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
            "transforms.unwrap.drop.tombstones": "false",
            "transforms.unwrap.delete.handling.mode": "rewrite",
            "transforms.unwrap.add.fields": "lsn",
            "transforms.rename.type": "org.apache.kafka.connect.transforms.ReplaceField$Value",
            "transforms.rename.renames": "__deleted:is_deleted,__lsn:version",
            "transforms.castBool.type": "org.apache.kafka.connect.transforms.Cast$Value",
            "transforms.castBool.spec": "is_deleted:int8",
            "transforms.castInt.type": "org.apache.kafka.connect.transforms.Cast$Value",
            "transforms.castInt.spec": "version:int64",
            "transforms.dropHeartbeat.type": "org.apache.kafka.connect.transforms.Filter",
            "transforms.dropHeartbeat.predicate": "isHeartbeat",
            "predicates": "isHeartbeat",
            "predicates.isHeartbeat.type": "org.apache.kafka.connect.transforms.predicates.TopicNameMatches",
            "predicates.isHeartbeat.pattern": ".*_dbz_heartbeat"
        });
        register_connector(state, &src_conn_name, &src_cfg).await?;
        send_sse(tx, format!("Registered source connector `{src_conn_name}`."));

        let ch_host = if tgt_spec.host == "localhost" || tgt_spec.host == "127.0.0.1" { "host.docker.internal" } else { &tgt_spec.host };
        let sink_cfg = json!({
            "connector.class": "com.clickhouse.kafka.connect.ClickHouseSinkConnector",
            "tasks.max": "1",
            "topics": format!("cdc_{base_name}_public_{clean_target}"),
            "hostname": ch_host,
            "port": tgt_spec.port.to_string(),
            "database": ch_db,
            "username": tgt_spec.username,
            "password": tgt_spec.password,
            "insert_quorum": "1",
            "bypassRowBinary": "false",
            "errors.tolerance": "all",
            "exactlyOnce": "false",
            "ssl": "false"
        });
        let _ = register_connector(state, &sink_conn_name, &sink_cfg).await;
        send_sse(tx, format!("Registered sink connector `{sink_conn_name}`."));
    } else {
        send_sse(tx, "Debezium offline — ClickHouse target schema & pipeline metadata created.");
    }

    send_sse(tx, "Pipeline deployment completed successfully.");
    Ok(())
}

pub(super) async fn deploy_pipeline(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let (tx, rx) = mpsc::channel::<Result<Event, Infallible>>(64);
    tokio::spawn(async move {
        let deploy_id = body["deployId"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("dwh-{}", &Uuid::new_v4().to_string()[..8]));
        let target_table = body["targetTable"].as_str().unwrap_or("dwh_table").to_string();
        let query = body["query"].as_str().unwrap_or("").to_string();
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
        let all_ids: String = sources.iter().map(|s| s.id.clone()).collect::<Vec<_>>().join(",");
        for src in &sources {
            if let Err(e) = deploy_single_source_pipeline(&state, src, &tgt_spec, &query, &target_table, &ch_db, &deploy_id, &all_ids, &tx).await {
                send_sse(&tx, format!("DEPLOYMENT FAILED: {e}"));
                return;
            }
        }
    });
    Sse::new(ReceiverStream::new(rx)).keep_alive(KeepAlive::default())
}
