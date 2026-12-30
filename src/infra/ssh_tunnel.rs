use std::collections::{HashMap, HashSet};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::sync::Mutex;

#[derive(Clone)]
pub struct SshTunnelConfig {
    pub ssh_host: String,
    pub ssh_port: u16,
    pub ssh_username: String,
    pub ssh_password: String,
    pub ssh_key_file: String,
    pub remote_host: String,
    pub remote_port: u16,
}

struct ActiveTunnel {
    target_key: String,
    local_port: u16,
    child: Child,
    _key_path: Option<PathBuf>,
}

fn tunnel_target_key(cfg: &SshTunnelConfig) -> String {
    format!(
        "{}@{}:{}->{}:{}",
        cfg.ssh_username.trim(),
        cfg.ssh_host.trim().to_ascii_lowercase(),
        cfg.ssh_port,
        cfg.remote_host.trim().to_ascii_lowercase(),
        cfg.remote_port
    )
}

#[derive(Clone)]
pub struct SshTunnelManager {
    tunnels: Arc<Mutex<HashMap<String, ActiveTunnel>>>,
}

impl SshTunnelManager {
    pub fn new() -> Self {
        Self {
            tunnels: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn get_or_open_tunnel(
        &self,
        conn_id: &str,
        cfg: &SshTunnelConfig,
    ) -> Result<u16, String> {
        self.get_or_open_tunnel_on_port(conn_id, cfg, None).await
    }

    pub async fn get_or_open_tunnel_on_port(
        &self,
        conn_id: &str,
        cfg: &SshTunnelConfig,
        preferred_port: Option<u16>,
    ) -> Result<u16, String> {
        let target_key = tunnel_target_key(cfg);
        let mut map = self.tunnels.lock().await;
        if let Some(existing) = map.get_mut(conn_id) {
            let port_matches = preferred_port.map(|p| existing.local_port == p).unwrap_or(true);
            let target_matches = existing.target_key == target_key;
            let alive = port_matches
                && target_matches
                && matches!(existing.child.try_wait(), Ok(None))
                && TcpStream::connect(("127.0.0.1", existing.local_port))
                    .await
                    .is_ok();
            if alive {
                return Ok(existing.local_port);
            }
            kill_tunnel_group(&mut existing.child).await;
            map.remove(conn_id);
        }

        // For dynamic (non-pinned) callers, reuse any healthy existing tunnel
        // pointing to the exact same SSH bastion + remote RDS host:port.
        if preferred_port.is_none() {
            let mut stale_key: Option<String> = None;
            for (k, existing) in map.iter_mut() {
                if existing.target_key == target_key {
                    let alive = matches!(existing.child.try_wait(), Ok(None))
                        && TcpStream::connect(("127.0.0.1", existing.local_port))
                            .await
                            .is_ok();
                    if alive {
                        return Ok(existing.local_port);
                    }
                    stale_key = Some(k.clone());
                    break;
                }
            }
            if let Some(k) = stale_key {
                if let Some(mut stale) = map.remove(&k) {
                    kill_tunnel_group(&mut stale.child).await;
                }
            }
        }

        let used_ports: HashSet<u16> = map
            .iter()
            .filter(|(k, _)| k.as_str() != conn_id)
            .map(|(_, v)| v.local_port)
            .collect();

        let local_port = match preferred_port {
            Some(p) if !used_ports.contains(&p) => {
                // Verify no external process is already bound to `p` before spawning autossh.
                match TcpListener::bind(("0.0.0.0", p)) {
                    Ok(listener) => {
                        drop(listener);
                        p
                    }
                    Err(e) => {
                        return Err(format!(
                            "Preferred SSH tunnel port {p} for {conn_id} is already bound by an external process ({e}); refusing to hijack or leak a tunnel."
                        ));
                    }
                }
            }
            Some(p) => {
                return Err(format!(
                    "Preferred SSH tunnel port {p} for {conn_id} is already owned by another active tunnel; fix the connector's database.port to a unique port."
                ));
            }
            None => allocate_deterministic_port(&target_key, &used_ports)?,
        };
        let mut key_path_opt = None;

        let forward_spec = format!(
            "0.0.0.0:{local_port}:{}:{}",
            cfg.remote_host.trim(),
            cfg.remote_port
        );
        let target = format!("{}@{}", cfg.ssh_username.trim(), cfg.ssh_host.trim());
        let port_str = cfg.ssh_port.to_string();

        let mut args = vec![
            "-M".to_string(),
            "0".to_string(),
            "-N".to_string(),
            "-o".to_string(),
            "StrictHostKeyChecking=no".to_string(),
            "-o".to_string(),
            "UserKnownHostsFile=/dev/null".to_string(),
            "-o".to_string(),
            "ServerAliveInterval=15".to_string(),
            "-o".to_string(),
            "ServerAliveCountMax=3".to_string(),
            "-o".to_string(),
            "ExitOnForwardFailure=yes".to_string(),
            "-o".to_string(),
            "ConnectTimeout=10".to_string(),
            "-o".to_string(),
            "TCPKeepAlive=yes".to_string(),
            "-p".to_string(),
            port_str,
            "-L".to_string(),
            forward_spec,
        ];

        let child = if !cfg.ssh_key_file.trim().is_empty() {
            let key_path = std::env::temp_dir().join(format!("darkosync_ssh_{conn_id}.pem"));
            let content = if cfg.ssh_key_file.ends_with('\n') {
                cfg.ssh_key_file.clone()
            } else {
                format!("{}\n", cfg.ssh_key_file)
            };
            tokio::fs::write(&key_path, content)
                .await
                .map_err(|e| format!("Gagal menulis SSH key file: {e}"))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600));
            }
            args.push("-i".to_string());
            args.push(key_path.to_string_lossy().to_string());
            args.push("-o".to_string());
            args.push("BatchMode=yes".to_string());
            args.push(target);
            key_path_opt = Some(key_path);

            let mut cmd = Command::new("autossh");
            cmd.env("AUTOSSH_GATETIME", "0")
                .args(&args)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .kill_on_drop(true);
            #[cfg(unix)]
            cmd.process_group(0);
            cmd.spawn()
                .map_err(|e| format!("Gagal menjalankan autossh: {e}"))?
        } else {
            args.push(target);
            let mut cmd = Command::new("sshpass");
            cmd.env("AUTOSSH_GATETIME", "0")
                .arg("-p")
                .arg(&cfg.ssh_password)
                .arg("autossh")
                .args(&args)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .kill_on_drop(true);
            #[cfg(unix)]
            cmd.process_group(0);
            cmd.spawn()
                .map_err(|e| format!("Gagal menjalankan sshpass/autossh: {e}"))?
        };

        let mut active = ActiveTunnel {
            target_key,
            local_port,
            child,
            _key_path: key_path_opt,
        };

        // Wait up to 6 seconds for local forward port to become ready
        for attempt in 0..30 {
            if let Ok(Some(status)) = active.child.try_wait() {
                return Err(format!("SSH tunnel keluar dengan status {status}"));
            }
            if TcpStream::connect(("127.0.0.1", local_port)).await.is_ok() {
                // Guard against another external process already holding `local_port`:
                // give `ssh -o ExitOnForwardFailure=yes` a moment to exit if bind failed.
                if attempt == 0 {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                if let Ok(Some(status)) = active.child.try_wait() {
                    return Err(format!(
                        "SSH tunnel gagal bind port {local_port} (kemungkinan dipakai proses lain), keluar dengan status {status}"
                    ));
                }
                map.insert(conn_id.to_string(), active);
                return Ok(local_port);
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }

        kill_tunnel_group(&mut active.child).await;
        Err("SSH tunnel timeout menunggu port lokal terbuka.".to_string())
    }
}

async fn kill_tunnel_group(child: &mut Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        // Kill the entire process group (autossh + spawned /usr/bin/ssh child)
        // so stale child ssh processes never remain orphaned holding ports.
        let _ = Command::new("kill")
            .arg("-9")
            .arg(format!("-{pid}"))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
    }
    let _ = child.kill().await;
    let _ = child.wait().await;
}

/// Deterministic port allocation using FNV-1a hash of the target key
/// into range 43100..=44999 (avoiding collisions across restarts).
/// Falls back to OS ephemeral port only if all probed slots are occupied.
fn allocate_deterministic_port(target_key: &str, used_ports: &HashSet<u16>) -> Result<u16, String> {
    const BASE: u16 = 43100;
    const SPAN: u16 = 1900; // 43100..=44999
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in target_key.as_bytes() {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    let start_offset = (hash % (SPAN as u64)) as u16;
    for step in 0..32u16 {
        let port = BASE + ((start_offset + step) % SPAN);
        if used_ports.contains(&port) {
            continue;
        }
        if let Ok(listener) = TcpListener::bind(("0.0.0.0", port)) {
            drop(listener);
            return Ok(port);
        }
    }
    for _ in 0..20 {
        let listener = TcpListener::bind("127.0.0.1:0")
            .map_err(|e| format!("Gagal alokasi port lokal SSH: {e}"))?;
        let port = listener
            .local_addr()
            .map_err(|e| format!("Gagal membaca port lokal: {e}"))?
            .port();
        drop(listener);
        if !used_ports.contains(&port) {
            return Ok(port);
        }
    }
    Err("Gagal menemukan port lokal SSH yang bebas.".to_string())
}
