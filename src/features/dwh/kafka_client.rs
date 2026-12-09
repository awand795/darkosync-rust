use serde_json::{json, Value};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn put_str(buf: &mut Vec<u8>, s: &str) {
    let b = s.as_bytes();
    buf.extend_from_slice(&(b.len() as i16).to_be_bytes());
    buf.extend_from_slice(b);
}

fn read_i16(cur: &mut &[u8]) -> Result<i16, String> {
    if cur.len() < 2 {
        return Err("EOF i16".into());
    }
    let v = i16::from_be_bytes([cur[0], cur[1]]);
    *cur = &cur[2..];
    Ok(v)
}

fn read_i32(cur: &mut &[u8]) -> Result<i32, String> {
    if cur.len() < 4 {
        return Err("EOF i32".into());
    }
    let v = i32::from_be_bytes([cur[0], cur[1], cur[2], cur[3]]);
    *cur = &cur[4..];
    Ok(v)
}

fn read_i64(cur: &mut &[u8]) -> Result<i64, String> {
    if cur.len() < 8 {
        return Err("EOF i64".into());
    }
    let v = i64::from_be_bytes([
        cur[0], cur[1], cur[2], cur[3], cur[4], cur[5], cur[6], cur[7],
    ]);
    *cur = &cur[8..];
    Ok(v)
}

fn read_str(cur: &mut &[u8]) -> Result<String, String> {
    let len = read_i16(cur)?;
    if len <= 0 {
        return Ok(String::new());
    }
    let ulen = len as usize;
    if cur.len() < ulen {
        return Err("EOF str".into());
    }
    let s = String::from_utf8_lossy(&cur[..ulen]).to_string();
    *cur = &cur[ulen..];
    Ok(s)
}

fn read_bytes_nullable<'a>(cur: &mut &'a [u8]) -> Result<Option<&'a [u8]>, String> {
    let len = read_i32(cur)?;
    if len < 0 {
        return Ok(None);
    }
    let ulen = len as usize;
    if cur.len() < ulen {
        return Err("EOF bytes".into());
    }
    let slice = &cur[..ulen];
    *cur = &cur[ulen..];
    Ok(Some(slice))
}

async fn kafka_rpc(addr: &str, api_key: i16, api_version: i16, body: &[u8]) -> Result<Vec<u8>, String> {
    let mut stream = tokio::time::timeout(Duration::from_millis(5000), TcpStream::connect(addr))
        .await
        .map_err(|_| format!("Kafka connect timeout: {addr}"))?
        .map_err(|e| format!("Kafka connect error ({addr}): {e}"))?;

    let mut frame = Vec::with_capacity(16 + body.len());
    frame.extend_from_slice(&api_key.to_be_bytes());
    frame.extend_from_slice(&api_version.to_be_bytes());
    frame.extend_from_slice(&1i32.to_be_bytes()); // correlation_id
    put_str(&mut frame, "darkosync-rust");
    frame.extend_from_slice(body);

    let len_bytes = (frame.len() as u32).to_be_bytes();
    tokio::time::timeout(Duration::from_millis(5000), async {
        stream.write_all(&len_bytes).await?;
        stream.write_all(&frame).await?;
        let mut rlen = [0u8; 4];
        stream.read_exact(&mut rlen).await?;
        let size = u32::from_be_bytes(rlen) as usize;
        if size > 8 * 1024 * 1024 {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "Frame too large"));
        }
        let mut resp = vec![0u8; size];
        stream.read_exact(&mut resp).await?;
        Ok(resp)
    })
    .await
    .map_err(|_| "Kafka RPC timeout".to_string())?
    .map_err(|e| format!("Kafka IO error: {e}"))
}

struct Broker {
    id: i32,
    addr: String,
}

async fn fetch_topic_partitions(bootstrap: &str, topic: &str) -> Result<(Vec<Broker>, Vec<(i32, i32)>), String> {
    let first_addr = bootstrap.split(',').next().unwrap_or(bootstrap).trim();
    let mut body = Vec::new();
    body.extend_from_slice(&1i32.to_be_bytes()); // 1 topic
    put_str(&mut body, topic);

    let resp = kafka_rpc(first_addr, 3, 0, &body).await?;
    let mut cur = &resp[4..]; // skip correlation_id
    let b_cnt = read_i32(&mut cur)?;
    let mut brokers = Vec::new();
    for _ in 0..b_cnt {
        let id = read_i32(&mut cur)?;
        let host = read_str(&mut cur)?;
        let port = read_i32(&mut cur)?;
        brokers.push(Broker { id, addr: format!("{host}:{port}") });
    }
    let t_cnt = read_i32(&mut cur)?;
    let mut parts = Vec::new();
    for _ in 0..t_cnt {
        let _err = read_i16(&mut cur)?;
        let _tname = read_str(&mut cur)?;
        let p_cnt = read_i32(&mut cur)?;
        for _ in 0..p_cnt {
            let _perr = read_i16(&mut cur)?;
            let pid = read_i32(&mut cur)?;
            let leader = read_i32(&mut cur)?;
            let rep_cnt = read_i32(&mut cur)?;
            for _ in 0..rep_cnt { let _ = read_i32(&mut cur)?; }
            let isr_cnt = read_i32(&mut cur)?;
            for _ in 0..isr_cnt { let _ = read_i32(&mut cur)?; }
            parts.push((pid, leader));
        }
    }
    Ok((brokers, parts))
}

async fn fetch_partition_offset(addr: &str, topic: &str, pid: i32, time_ms: i64) -> Result<i64, String> {
    let mut body = Vec::new();
    body.extend_from_slice(&(-1i32).to_be_bytes()); // replica_id
    body.extend_from_slice(&1i32.to_be_bytes()); // 1 topic
    put_str(&mut body, topic);
    body.extend_from_slice(&1i32.to_be_bytes()); // 1 partition
    body.extend_from_slice(&pid.to_be_bytes());
    body.extend_from_slice(&time_ms.to_be_bytes());
    body.extend_from_slice(&1i32.to_be_bytes()); // max_num_offsets

    let resp = kafka_rpc(addr, 2, 0, &body).await?;
    let mut cur = &resp[4..];
    let _tcnt = read_i32(&mut cur)?;
    let _tname = read_str(&mut cur)?;
    let _pcnt = read_i32(&mut cur)?;
    let _pid = read_i32(&mut cur)?;
    let _err = read_i16(&mut cur)?;
    let ocnt = read_i32(&mut cur)?;
    if ocnt > 0 {
        read_i64(&mut cur)
    } else {
        Ok(0)
    }
}

pub async fn get_consumer_group_lag(bootstrap: &str, group_id: &str, topics: &[String]) -> Option<i64> {
    if topics.is_empty() || bootstrap.trim().is_empty() {
        return None;
    }
    let first_addr = bootstrap.split(',').next().unwrap_or(bootstrap).trim();
    let mut fc_body = Vec::new();
    put_str(&mut fc_body, group_id);
    let fc_resp = kafka_rpc(first_addr, 10, 0, &fc_body).await.ok()?;
    let mut cur = &fc_resp[4..];
    if read_i16(&mut cur).ok()? != 0 {
        return None;
    }
    let _coord_id = read_i32(&mut cur).ok()?;
    let coord_host = read_str(&mut cur).ok()?;
    let coord_port = read_i32(&mut cur).ok()?;
    let coord_addr = format!("{coord_host}:{coord_port}");

    let mut total_lag = 0i64;
    let mut had_any = false;

    for topic in topics {
        let Ok((brokers, parts)) = fetch_topic_partitions(bootstrap, topic).await else {
            continue;
        };
        if parts.is_empty() {
            continue;
        }
        let mut of_body = Vec::new();
        put_str(&mut of_body, group_id);
        of_body.extend_from_slice(&1i32.to_be_bytes());
        put_str(&mut of_body, topic);
        of_body.extend_from_slice(&(parts.len() as i32).to_be_bytes());
        for (pid, _) in &parts {
            of_body.extend_from_slice(&pid.to_be_bytes());
        }
        let Ok(of_resp) = kafka_rpc(&coord_addr, 9, 1, &of_body).await else {
            continue;
        };
        let mut ocur = &of_resp[4..];
        let _tcnt = read_i32(&mut ocur).ok()?;
        let _tn = read_str(&mut ocur).ok()?;
        let pcnt = read_i32(&mut ocur).ok()?;
        for _ in 0..pcnt {
            let pid = read_i32(&mut ocur).ok()?;
            let committed = read_i64(&mut ocur).ok()?;
            let _meta = read_str(&mut ocur).ok()?;
            let err = read_i16(&mut ocur).ok()?;
            if err == 0 && committed >= 0 {
                if let Some((_, leader_id)) = parts.iter().find(|p| p.0 == pid) {
                    if let Some(b) = brokers.iter().find(|x| x.id == *leader_id) {
                        if let Ok(latest) = fetch_partition_offset(&b.addr, topic, pid, -1).await {
                            had_any = true;
                            total_lag += (latest - committed).max(0);
                        }
                    }
                }
            }
        }
    }

    if had_any { Some(total_lag) } else { None }
}

pub async fn peek_topic_last_records(bootstrap: &str, topic: &str, per_part: i64) -> Result<Vec<Value>, String> {
    let (brokers, parts) = fetch_topic_partitions(bootstrap, topic).await?;
    let mut records = Vec::new();

    for (pid, leader_id) in parts {
        let Some(broker) = brokers.iter().find(|b| b.id == leader_id) else { continue };
        let earliest = fetch_partition_offset(&broker.addr, topic, pid, -2).await.unwrap_or(0);
        let latest = fetch_partition_offset(&broker.addr, topic, pid, -1).await.unwrap_or(0);
        if latest <= earliest {
            continue;
        }
        let fetch_off = (latest - per_part).max(earliest);

fn read_varint(cur: &mut &[u8]) -> Result<i64, String> {
    let mut result: u64 = 0;
    let mut shift = 0u32;
    loop {
        if cur.is_empty() {
            return Err("EOF varint".into());
        }
        let b = cur[0];
        *cur = &cur[1..];
        result |= ((b & 0x7F) as u64) << shift;
        if (b & 0x80) == 0 {
            break;
        }
        shift += 7;
        if shift >= 64 {
            return Err("Varint overflow".into());
        }
    }
    // Zigzag decode
    Ok(((result >> 1) as i64) ^ (-((result & 1) as i64)))
}

fn decode_record_batch_v2(batch: &[u8], pid: i32, records: &mut Vec<Value>) {
    // batch starts after baseOffset(8) + batchLength(4)
    // Remaining header: partitionLeaderEpoch(4) + magic(1) + crc(4) + attributes(2) + lastOffsetDelta(4)
    //   + baseTimestamp(8) + maxTimestamp(8) + producerId(8) + producerEpoch(2) + baseSequence(4) + recordsCount(4) = 49 bytes
    if batch.len() < 49 {
        return;
    }
    let attributes = i16::from_be_bytes([batch[9], batch[10]]);
    let compression = attributes & 0x07;
    if compression != 0 {
        // Compressed batches skipped safely
        return;
    }
    let base_ts = i64::from_be_bytes(batch[15..23].try_into().unwrap_or([0; 8]));
    let rec_count = i32::from_be_bytes(batch[45..49].try_into().unwrap_or([0; 4]));
    let mut rcur = &batch[49..];
    for _ in 0..rec_count.max(0) {
        let Ok(rec_len) = read_varint(&mut rcur) else { break };
        if rec_len <= 0 || rcur.len() < rec_len as usize {
            break;
        }
        let mut item = &rcur[..rec_len as usize];
        rcur = &rcur[rec_len as usize..];
        if item.is_empty() {
            continue;
        }
        item = &item[1..]; // attributes
        let ts_delta = read_varint(&mut item).unwrap_or(0);
        let off_delta = read_varint(&mut item).unwrap_or(0);
        let key_len = read_varint(&mut item).unwrap_or(-1);
        let key_str = if key_len > 0 && item.len() >= key_len as usize {
            let s = String::from_utf8_lossy(&item[..key_len as usize]).to_string();
            item = &item[key_len as usize..];
            s
        } else {
            String::new()
        };
        let val_len = read_varint(&mut item).unwrap_or(-1);
        let val_str = if val_len > 0 && item.len() >= val_len as usize {
            String::from_utf8_lossy(&item[..val_len as usize]).to_string()
        } else {
            String::new()
        };
        if !val_str.is_empty() || !key_str.is_empty() {
            records.push(json!({
                "partition": pid,
                "offset": off_delta,
                "key": key_str,
                "value": val_str,
                "timestamp": base_ts.saturating_add(ts_delta)
            }));
        }
    }
}

        let mut f_body = Vec::new();
        f_body.extend_from_slice(&(-1i32).to_be_bytes()); // replica_id
        f_body.extend_from_slice(&500i32.to_be_bytes()); // max_wait_ms
        f_body.extend_from_slice(&1i32.to_be_bytes()); // min_bytes
        f_body.extend_from_slice(&(1024 * 512i32).to_be_bytes()); // max_bytes (Fetch v4)
        f_body.push(0u8); // isolation_level = READ_UNCOMMITTED (Fetch v4)
        f_body.extend_from_slice(&1i32.to_be_bytes()); // topics count
        put_str(&mut f_body, topic);
        f_body.extend_from_slice(&1i32.to_be_bytes()); // partitions count
        f_body.extend_from_slice(&pid.to_be_bytes());
        f_body.extend_from_slice(&fetch_off.to_be_bytes());
        f_body.extend_from_slice(&(1024 * 512i32).to_be_bytes()); // partition max_bytes 512KB

        if let Ok(resp) = kafka_rpc(&broker.addr, 1, 4, &f_body).await {
            if resp.len() > 20 {
                let mut cur = &resp[4..];
                let _throttle_ms = read_i32(&mut cur).unwrap_or(0);
                let _tcnt = read_i32(&mut cur).unwrap_or(0);
                let _tn = read_str(&mut cur).unwrap_or_default();
                let _pcnt = read_i32(&mut cur).unwrap_or(0);
                let _pid = read_i32(&mut cur).unwrap_or(0);
                let _err = read_i16(&mut cur).unwrap_or(-1);
                let _hwm = read_i64(&mut cur).unwrap_or(0);
                let _lso = read_i64(&mut cur).unwrap_or(0);
                let aborted_cnt = read_i32(&mut cur).unwrap_or(0);
                for _ in 0..aborted_cnt.max(0) {
                    let _ = read_i64(&mut cur);
                    let _ = read_i64(&mut cur);
                }
                if let Ok(Some(mut msg_set)) = read_bytes_nullable(&mut cur) {
                    while msg_set.len() >= 12 {
                        let base_off = read_i64(&mut msg_set).unwrap_or(0);
                        let msize = read_i32(&mut msg_set).unwrap_or(-1);
                        if msize <= 0 || msg_set.len() < msize as usize {
                            break;
                        }
                        let mut mcur = &msg_set[..msize as usize];
                        msg_set = &msg_set[msize as usize..];
                        // Check RecordBatch v2 magic byte at index 4 (after 4-byte partitionLeaderEpoch)
                        if mcur.len() >= 49 && mcur[4] == 2 {
                            let start_len = records.len();
                            decode_record_batch_v2(mcur, pid, &mut records);
                            for rec in &mut records[start_len..] {
                                if let Some(delta) = rec["offset"].as_i64() {
                                    rec["offset"] = json!(base_off.saturating_add(delta));
                                }
                            }
                        } else if mcur.len() >= 6 {
                            let _crc = read_i32(&mut mcur);
                            let magic = mcur[0];
                            mcur = &mcur[2..];
                            let mut ts = 0i64;
                            if magic >= 1 && mcur.len() >= 8 {
                                ts = read_i64(&mut mcur).unwrap_or(0);
                            }
                            let key_str = read_bytes_nullable(&mut mcur)
                                .ok()
                                .flatten()
                                .map(|b| String::from_utf8_lossy(b).to_string())
                                .unwrap_or_default();
                            let val_str = read_bytes_nullable(&mut mcur)
                                .ok()
                                .flatten()
                                .map(|b| String::from_utf8_lossy(b).to_string())
                                .unwrap_or_default();
                            if !val_str.is_empty() || !key_str.is_empty() {
                                records.push(json!({
                                    "partition": pid,
                                    "offset": base_off,
                                    "key": key_str,
                                    "value": val_str,
                                    "timestamp": ts
                                }));
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(records)
}
