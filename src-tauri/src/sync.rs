use crate::config::{
    load_config, load_sync_state, save_config, save_sync_state, ActivityItem, AppConfig,
    AppSnapshot, ConfigPatch, NotificationItem, PublicConfig, RouteInfo, SyncFileRecord,
    SyncState, SyncStats,
};
use chrono::Local;
use futures_util::StreamExt;
use notify::{Config as NotifyConfig, RecommendedWatcher, RecursiveMode, Watcher};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tauri::{AppHandle, Emitter};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::RwLock;
use walkdir::WalkDir;

const CHUNK_SIZE_BYTES: usize = 20 * 1024 * 1024;
const ONLINE_CHUNK_THRESHOLD: u64 = 50 * 1024 * 1024;
const LOCAL_CHUNK_THRESHOLD: u64 = 200 * 1024 * 1024;

#[derive(Debug, Deserialize)]
struct PingResp {
    ok: bool,
}

#[derive(Debug, Clone, Deserialize)]
struct ManifestEntry {
    path: String,
    is_dir: bool,
    #[serde(default)]
    size: u64,
    #[serde(default)]
    mtime_ms: i64,
    #[serde(default)]
    etag: String,
}

#[derive(Debug, Deserialize)]
struct ManifestResp {
    ok: bool,
    #[serde(default)]
    count: usize,
    #[serde(default)]
    entries: Vec<ManifestEntry>,
}

#[derive(Debug, Deserialize)]
struct ChunkInitResp {
    upload_id: String,
    #[serde(default)]
    chunk_size: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TestConnResult {
    pub ok: bool,
    pub error: Option<String>,
    pub route_label: Option<String>,
    pub latency_ms: Option<u64>,
    pub file_count: Option<usize>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MountResult {
    pub ok: bool,
    pub mount_path: Option<String>,
    pub route_label: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchHit {
    pub name: String,
    pub path: String,
    pub size: u64,
    pub status: String,
    pub ts: i64,
}

struct LocalItem {
    abs_path: PathBuf,
    is_dir: bool,
    size: u64,
    mtime_ms: i64,
}

struct InnerState {
    config: AppConfig,
    route: RouteInfo,
    status: String,
    paused: bool,
    last_synced_at: Option<i64>,
    activities: Vec<ActivityItem>,
    notifications: Vec<NotificationItem>,
    stats: SyncStats,
    sync_state: SyncState,
    remote_index: Vec<ManifestEntry>,
}

pub struct SyncEngine {
    inner: RwLock<InnerState>,
    sync_running: AtomicBool,
    client: Client,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn is_ignored_rel(rel: &str) -> bool {
    if rel.is_empty() {
        return true;
    }
    for part in rel.split('/').filter(|s| !s.is_empty()) {
        if matches!(
            part,
            ".DS_Store"
                | "Thumbs.db"
                | "desktop.ini"
                | ".Spotlight-V100"
                | ".Trashes"
                | ".fseventsd"
                | ".TemporaryItems"
                | ".moes-trash"
                | ".moes-versions"
        ) {
            return true;
        }
        if part.starts_with(".moes-tmp-")
            || part.starts_with("~$")
            || part.ends_with(".crdownload")
            || part.ends_with(".part")
        {
            return true;
        }
    }
    false
}

fn format_conflict_name(rel_path: &str) -> String {
    let p = Path::new(rel_path);
    let parent = p.parent().and_then(|x| x.to_str()).unwrap_or("");
    let stem = p.file_stem().and_then(|x| x.to_str()).unwrap_or("file");
    let ext = p.extension().and_then(|x| x.to_str()).unwrap_or("");
    let stamp = Local::now().format("%Y-%m-%d %H-%M").to_string();
    let base = if ext.is_empty() {
        format!("{} (conflict {})", stem, stamp)
    } else {
        format!("{} (conflict {}).{}", stem, stamp, ext)
    };
    if parent.is_empty() {
        base
    } else {
        format!("{}/{}", parent.replace('\\', "/"), base)
    }
}

fn rel_to_local(root: &Path, rel: &str) -> PathBuf {
    let mut out = root.to_path_buf();
    for seg in rel.split('/').filter(|s| !s.is_empty()) {
        out.push(seg);
    }
    out
}

fn walk_local_dir(root: &Path, remote_prefix: &str) -> HashMap<String, LocalItem> {
    let mut map = HashMap::new();
    if !root.exists() {
        return map;
    }
    for entry in WalkDir::new(root).into_iter().filter_map(|e| e.ok()) {
        let abs = entry.path();
        if abs == root {
            continue;
        }
        let rel_os = match abs.strip_prefix(root) {
            Ok(r) => r,
            Err(_) => continue,
        };
        let rel_posix = rel_os.to_string_lossy().replace('\\', "/");
        if is_ignored_rel(&rel_posix) {
            continue;
        }
        let remote_path = if remote_prefix.is_empty() {
            rel_posix
        } else {
            format!("{}/{}", remote_prefix, rel_posix)
        };
        let meta = match entry.metadata() {
            Ok(m) => m,
            Err(_) => continue,
        };
        let mtime_ms = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        map.insert(
            remote_path,
            LocalItem {
                abs_path: abs.to_path_buf(),
                is_dir: meta.is_dir(),
                size: if meta.is_file() { meta.len() } else { 0 },
                mtime_ms,
            },
        );
    }
    map
}

impl SyncEngine {
    pub fn new() -> Arc<Self> {
        let cfg = load_config();
        let st = load_sync_state();
        let initial_status = if cfg.token.is_empty() {
            "unconfigured".to_string()
        } else {
            "idle".to_string()
        };
        let client = Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .build()
            .unwrap_or_else(|_| Client::new());

        Arc::new(Self {
            inner: RwLock::new(InnerState {
                config: cfg,
                route: RouteInfo::default(),
                status: initial_status,
                paused: false,
                last_synced_at: None,
                activities: Vec::new(),
                notifications: Vec::new(),
                stats: SyncStats::default(),
                sync_state: st,
                remote_index: Vec::new(),
            }),
            sync_running: AtomicBool::new(false),
            client,
        })
    }

    pub async fn snapshot(&self) -> AppSnapshot {
        let g = self.inner.read().await;
        let platform = if cfg!(target_os = "macos") {
            "darwin"
        } else if cfg!(target_os = "windows") {
            "win32"
        } else {
            "linux"
        };
        AppSnapshot {
            config: PublicConfig::from(&g.config),
            route: g.route.clone(),
            status: g.status.clone(),
            paused: g.paused,
            last_synced_at: g.last_synced_at,
            activities: g.activities.iter().take(120).cloned().collect(),
            notifications: g.notifications.iter().take(50).cloned().collect(),
            stats: g.stats.clone(),
            platform: platform.to_string(),
        }
    }

    pub async fn emit_state(&self, app: &AppHandle) {
        let snap = self.snapshot().await;
        let _ = app.emit("state-update", snap);
    }

    pub async fn get_config(&self) -> AppConfig {
        self.inner.read().await.config.clone()
    }

    pub async fn apply_config_patch(&self, patch: ConfigPatch, app: &AppHandle) -> AppSnapshot {
        {
            let mut g = self.inner.write().await;
            if let Some(t) = patch.token {
                if !t.is_empty() {
                    g.config.token = t;
                }
            }
            if let Some(v) = patch.lan_url {
                g.config.lan_url = v;
            }
            if let Some(v) = patch.tailscale_url {
                g.config.tailscale_url = v;
            }
            if let Some(v) = patch.online_url {
                g.config.online_url = v;
            }
            if let Some(v) = patch.sync_dir {
                if !v.is_empty() {
                    g.config.sync_dir = v;
                }
            }
            if let Some(v) = patch.sync_mode {
                g.config.sync_mode = v;
            }
            if let Some(v) = patch.extra_folders {
                g.config.extra_folders = v;
            }
            if let Some(v) = patch.bandwidth_limit_kbps {
                g.config.bandwidth_limit_kbps = v;
            }
            if let Some(v) = patch.launch_at_login {
                g.config.launch_at_login = v;
            }
            if let Some(v) = patch.user_name {
                if !v.is_empty() {
                    g.config.user_name = v;
                }
            }
            if g.config.token.is_empty() {
                g.status = "unconfigured".to_string();
            } else if g.status == "unconfigured" {
                g.status = "idle".to_string();
            }
            save_config(&g.config);
        }
        self.emit_state(app).await;
        self.snapshot().await
    }

    pub async fn toggle_pause(&self, app: &AppHandle) -> AppSnapshot {
        let should_sync;
        {
            let mut g = self.inner.write().await;
            g.paused = !g.paused;
            g.status = if g.paused {
                "paused".to_string()
            } else if g.route.kind == "offline" {
                "offline".to_string()
            } else {
                "idle".to_string()
            };
            should_sync = !g.paused && !g.config.token.is_empty();
        }
        self.emit_state(app).await;
        if should_sync {
            let snap = self.snapshot().await;
            return snap;
        }
        self.snapshot().await
    }

    pub async fn clear_notifications(&self, app: &AppHandle) -> AppSnapshot {
        self.inner.write().await.notifications.clear();
        self.emit_state(app).await;
        self.snapshot().await
    }

    pub async fn search_files(&self, query: &str) -> Vec<SearchHit> {
        let q = query.trim().to_lowercase();
        if q.is_empty() {
            return Vec::new();
        }
        let g = self.inner.read().await;
        g.remote_index
            .iter()
            .filter(|e| !e.is_dir && e.path.to_lowercase().contains(&q))
            .take(60)
            .map(|e| SearchHit {
                name: Path::new(&e.path)
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or(&e.path)
                    .to_string(),
                path: e.path.clone(),
                size: e.size,
                status: "Synced".to_string(),
                ts: e.mtime_ms,
            })
            .collect()
    }

    async fn push_activity(
        &self,
        app: &AppHandle,
        rel_path: &str,
        size: u64,
        action: &str,
        direction: &str,
        status: &str,
    ) {
        {
            let mut g = self.inner.write().await;
            let name = Path::new(rel_path)
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or(rel_path)
                .to_string();
            let route_kind = g.route.kind.clone();
            if action != "Deleted" {
                g.activities.retain(|a| a.path != rel_path || a.action == "Deleted");
            }
            let act_id = format!("{}-{}", now_ms(), g.activities.len());
            g.activities.insert(
                0,
                ActivityItem {
                    id: act_id,
                    name,
                    path: rel_path.to_string(),
                    size,
                    action: action.to_string(),
                    direction: direction.to_string(),
                    status: status.to_string(),
                    route_kind,
                    ts: now_ms(),
                },
            );
            if g.activities.len() > 200 {
                g.activities.truncate(200);
            }
        }
        self.emit_state(app).await;
    }

    async fn push_notification(&self, app: &AppHandle, title: &str, detail: &str, level: &str) {
        {
            let mut g = self.inner.write().await;
            let notif_id = format!("{}-{}", now_ms(), g.notifications.len());
            g.notifications.insert(
                0,
                NotificationItem {
                    id: notif_id,
                    title: title.to_string(),
                    detail: detail.to_string(),
                    level: level.to_string(),
                    ts: now_ms(),
                },
            );
            if g.notifications.len() > 60 {
                g.notifications.truncate(60);
            }
        }
        self.emit_state(app).await;
    }

    async fn ping_url(&self, base_url: &str, timeout_ms: u64) -> Option<(String, u64)> {
        let clean = base_url.trim().trim_end_matches('/').to_string();
        if clean.is_empty() {
            return None;
        }
        let url = format!("{}/api/sync/ping", clean);
        let t0 = Instant::now();
        let resp = self
            .client
            .get(&url)
            .timeout(Duration::from_millis(timeout_ms))
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let body: PingResp = resp.json().await.ok()?;
        if body.ok {
            Some((clean, t0.elapsed().as_millis() as u64))
        } else {
            None
        }
    }

    pub async fn probe_route(&self, app: Option<&AppHandle>) -> RouteInfo {
        let (lan_url, ts_url, online_url, prev_kind, sync_mode, has_token) = {
            let g = self.inner.read().await;
            (
                g.config.lan_url.clone(),
                g.config.tailscale_url.clone(),
                g.config.online_url.clone(),
                g.route.kind.clone(),
                g.config.sync_mode.clone(),
                !g.config.token.is_empty(),
            )
        };

        let candidates = [
            ("lan", "LAN Lokal", lan_url, 450u64),
            ("tailscale", "Tailscale VPN", ts_url, 750u64),
            ("online", "Cloud Online", online_url, 4000u64),
        ];

        for (kind, label, url, timeout) in candidates {
            if let Some((clean, latency)) = self.ping_url(&url, timeout).await {
                let info = RouteInfo {
                    kind: kind.to_string(),
                    label: label.to_string(),
                    url: clean,
                    latency_ms: Some(latency),
                    last_checked: Some(now_ms()),
                };
                {
                    let mut g = self.inner.write().await;
                    g.route = info.clone();
                    if g.status == "offline" && !g.config.token.is_empty() && !g.paused {
                        g.status = "idle".to_string();
                    }
                }
                if prev_kind != "offline" && prev_kind != kind {
                    if let Some(a) = app {
                        self.push_notification(
                            a,
                            "Jalur koneksi berpindah",
                            &format!("Otomatis beralih ke {} ({} ms)", label, latency),
                            "info",
                        )
                        .await;
                        if sync_mode == "stream" && has_token {
                            let _ = self.unmount_webdav().await;
                            let _ = self.mount_webdav_with_route(a, info.clone()).await;
                        }
                    }
                } else if let Some(a) = app {
                    self.emit_state(a).await;
                }
                return info;
            }
        }

        let offline = RouteInfo {
            kind: "offline".to_string(),
            label: "Offline".to_string(),
            url: String::new(),
            latency_ms: None,
            last_checked: Some(now_ms()),
        };
        {
            let mut g = self.inner.write().await;
            g.route = offline.clone();
            if !g.config.token.is_empty() && !g.paused {
                g.status = "offline".to_string();
            }
        }
        if let Some(a) = app {
            self.emit_state(a).await;
        }
        offline
    }

    pub async fn test_connection(
        &self,
        token_opt: Option<String>,
        lan_url: String,
        ts_url: String,
        online_url: String,
    ) -> TestConnResult {
        let token = match token_opt {
            Some(t) if !t.trim().is_empty() => t.trim().to_string(),
            _ => self.inner.read().await.config.token.clone(),
        };

        let candidates = [
            ("LAN Lokal", lan_url, 600u64),
            ("Tailscale VPN", ts_url, 900u64),
            ("Cloud Online", online_url, 4500u64),
        ];

        let mut hit = None;
        for (label, url, timeout) in candidates {
            if let Some((clean, ms)) = self.ping_url(&url, timeout).await {
                hit = Some((label.to_string(), clean, ms));
                break;
            }
        }

        let (label, base_url, latency) = match hit {
            Some(v) => v,
            None => {
                return TestConnResult {
                    ok: false,
                    error: Some("Semua jalur (LAN, Tailscale, Online) tidak terjangkau.".into()),
                    route_label: None,
                    latency_ms: None,
                    file_count: None,
                }
            }
        };

        if token.is_empty() {
            return TestConnResult {
                ok: false,
                error: Some("Token desktop belum diisi.".into()),
                route_label: Some(label),
                latency_ms: Some(latency),
                file_count: None,
            };
        }

        let url = format!("{}/api/sync/manifest?path=&hash=0", base_url);
        match self
            .client
            .get(&url)
            .header("X-Moes-Desktop-Token", &token)
            .timeout(Duration::from_secs(10))
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                if let Ok(m) = resp.json::<ManifestResp>().await {
                    if m.ok {
                        return TestConnResult {
                            ok: true,
                            error: None,
                            route_label: Some(label),
                            latency_ms: Some(latency),
                            file_count: Some(m.count),
                        };
                    }
                }
                TestConnResult {
                    ok: false,
                    error: Some("Respons manifest server tidak valid.".into()),
                    route_label: Some(label),
                    latency_ms: Some(latency),
                    file_count: None,
                }
            }
            Ok(resp) if resp.status().as_u16() == 401 => TestConnResult {
                ok: false,
                error: Some("Token tidak valid atau sudah dicabut di Moes Drive.".into()),
                route_label: Some(label),
                latency_ms: Some(latency),
                file_count: None,
            },
            Ok(resp) => TestConnResult {
                ok: false,
                error: Some(format!("Server merespons HTTP {}", resp.status().as_u16())),
                route_label: Some(label),
                latency_ms: Some(latency),
                file_count: None,
            },
            Err(e) => TestConnResult {
                ok: false,
                error: Some(format!("Gagal terhubung: {}", e)),
                route_label: Some(label),
                latency_ms: Some(latency),
                file_count: None,
            },
        }
    }

    async fn ensure_remote_dir(&self, base_url: &str, token: &str, dir: &str) {
        if dir.is_empty() || dir == "." {
            return;
        }
        let url = format!("{}/api/mkdir", base_url);
        let _ = self
            .client
            .post(&url)
            .header("X-Moes-Desktop-Token", token)
            .json(&serde_json::json!({ "path": dir }))
            .timeout(Duration::from_secs(15))
            .send()
            .await;
    }

    async fn upload_file(
        &self,
        app: &AppHandle,
        base_url: &str,
        route_kind: &str,
        token: &str,
        abs_path: &Path,
        remote_path: &str,
        size: u64,
    ) -> Result<(), String> {
        self.push_activity(app, remote_path, size, "Uploading", "up", "Uploading...")
            .await;

        if let Some(parent) = Path::new(remote_path).parent().and_then(|p| p.to_str()) {
            let parent_posix = parent.replace('\\', "/");
            if !parent_posix.is_empty() && parent_posix != "." {
                self.ensure_remote_dir(base_url, token, &parent_posix).await;
            }
        }

        let threshold = if route_kind == "online" {
            ONLINE_CHUNK_THRESHOLD
        } else {
            LOCAL_CHUNK_THRESHOLD
        };

        if size > threshold {
            self.upload_chunked(app, base_url, token, abs_path, remote_path, size)
                .await?;
        } else {
            let data = tokio::fs::read(abs_path)
                .await
                .map_err(|e| format!("Baca file gagal: {}", e))?;
            let url = format!(
                "{}/api/sync/file?path={}",
                base_url,
                urlencoding::encode(remote_path)
            );
            let resp = self
                .client
                .put(&url)
                .header("X-Moes-Desktop-Token", token)
                .header("Content-Type", "application/octet-stream")
                .body(data)
                .timeout(Duration::from_secs(600))
                .send()
                .await
                .map_err(|e| format!("Upload gagal: {}", e))?;
            if !resp.status().is_success() {
                return Err(format!("Upload HTTP {}", resp.status().as_u16()));
            }
        }

        self.push_activity(app, remote_path, size, "Synced", "up", "Synced")
            .await;
        Ok(())
    }

    async fn upload_chunked(
        &self,
        app: &AppHandle,
        base_url: &str,
        token: &str,
        abs_path: &Path,
        remote_path: &str,
        total_size: u64,
    ) -> Result<(), String> {
        let init_url = format!("{}/api/upload/chunk/init", base_url);
        let init_resp = self
            .client
            .post(&init_url)
            .header("X-Moes-Desktop-Token", token)
            .json(&serde_json::json!({
                "path": remote_path,
                "total_size": total_size,
                "chunk_size": CHUNK_SIZE_BYTES
            }))
            .timeout(Duration::from_secs(20))
            .send()
            .await
            .map_err(|e| format!("Chunk init gagal: {}", e))?;

        if !init_resp.status().is_success() {
            return Err(format!("Chunk init HTTP {}", init_resp.status().as_u16()));
        }
        let init_data: ChunkInitResp = init_resp
            .json()
            .await
            .map_err(|e| format!("Chunk init parse: {}", e))?;
        let chunk_size = if init_data.chunk_size > 0 {
            init_data.chunk_size
        } else {
            CHUNK_SIZE_BYTES
        };
        let total_chunks = ((total_size as usize) + chunk_size - 1) / chunk_size;

        let mut file = tokio::fs::File::open(abs_path)
            .await
            .map_err(|e| format!("Buka file gagal: {}", e))?;
        let mut hasher = Sha256::new();
        let mut buf = vec![0u8; chunk_size];

        for idx in 0..total_chunks {
            let mut filled = 0usize;
            while filled < chunk_size {
                let n = file
                    .read(&mut buf[filled..])
                    .await
                    .map_err(|e| format!("Baca chunk: {}", e))?;
                if n == 0 {
                    break;
                }
                filled += n;
            }
            let slice = buf[..filled].to_vec();
            hasher.update(&slice);

            let pct = ((idx + 1) * 100) / total_chunks.max(1);
            self.push_activity(
                app,
                remote_path,
                total_size,
                "Uploading",
                "up",
                &format!("Uploading {}%", pct),
            )
            .await;

            let put_url = format!(
                "{}/api/upload/chunk/{}/{}",
                base_url,
                urlencoding::encode(&init_data.upload_id),
                idx
            );
            let resp = self
                .client
                .put(&put_url)
                .header("X-Moes-Desktop-Token", token)
                .header("Content-Type", "application/octet-stream")
                .body(slice)
                .timeout(Duration::from_secs(300))
                .send()
                .await
                .map_err(|e| format!("Chunk #{} gagal: {}", idx, e))?;
            if !resp.status().is_success() {
                return Err(format!("Chunk #{} HTTP {}", idx, resp.status().as_u16()));
            }
        }

        let expected_sha = hex::encode(hasher.finalize());
        let done_url = format!(
            "{}/api/upload/chunk/{}/complete",
            base_url,
            urlencoding::encode(&init_data.upload_id)
        );
        let done_resp = self
            .client
            .post(&done_url)
            .header("X-Moes-Desktop-Token", token)
            .json(&serde_json::json!({
                "path": remote_path,
                "total_chunks": total_chunks,
                "expected_sha256": expected_sha
            }))
            .timeout(Duration::from_secs(120))
            .send()
            .await
            .map_err(|e| format!("Chunk complete gagal: {}", e))?;
        if !done_resp.status().is_success() {
            return Err(format!(
                "Chunk complete HTTP {}",
                done_resp.status().as_u16()
            ));
        }
        Ok(())
    }

    async fn download_file(
        &self,
        app: &AppHandle,
        base_url: &str,
        token: &str,
        remote_path: &str,
        abs_dest: &Path,
        size: u64,
    ) -> Result<(), String> {
        self.push_activity(app, remote_path, size, "Downloading", "down", "Downloading...")
            .await;

        if let Some(parent) = abs_dest.parent() {
            let _ = tokio::fs::create_dir_all(parent).await;
        }
        let tmp_name = format!(".moes-tmp-{}", now_ms());
        let tmp_path = abs_dest
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(tmp_name);

        let url = format!(
            "{}/api/download?path={}",
            base_url,
            urlencoding::encode(remote_path)
        );
        let resp = self
            .client
            .get(&url)
            .header("X-Moes-Desktop-Token", token)
            .timeout(Duration::from_secs(600))
            .send()
            .await
            .map_err(|e| format!("Download gagal: {}", e))?;
        if !resp.status().is_success() {
            return Err(format!("Download HTTP {}", resp.status().as_u16()));
        }

        let mut out = tokio::fs::File::create(&tmp_path)
            .await
            .map_err(|e| format!("Buat file lokal: {}", e))?;
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let bytes = chunk.map_err(|e| format!("Stream error: {}", e))?;
            out.write_all(&bytes)
                .await
                .map_err(|e| format!("Tulis file: {}", e))?;
        }
        out.flush().await.map_err(|e| format!("Flush: {}", e))?;
        drop(out);

        tokio::fs::rename(&tmp_path, abs_dest)
            .await
            .map_err(|e| format!("Rename: {}", e))?;

        self.push_activity(app, remote_path, size, "Synced", "down", "Synced")
            .await;
        Ok(())
    }

    async fn delete_remote(&self, app: &AppHandle, base_url: &str, token: &str, remote_path: &str) {
        let url = format!(
            "{}/api/delete?path={}",
            base_url,
            urlencoding::encode(remote_path)
        );
        if let Ok(resp) = self
            .client
            .delete(&url)
            .header("X-Moes-Desktop-Token", token)
            .timeout(Duration::from_secs(15))
            .send()
            .await
        {
            if resp.status().is_success() {
                self.push_activity(app, remote_path, 0, "Deleted", "del", "Moved to Trash")
                    .await;
            }
        }
    }

    pub async fn sync_now(&self, app: &AppHandle) {
        let (cfg, paused) = {
            let g = self.inner.read().await;
            (g.config.clone(), g.paused)
        };
        if cfg.token.is_empty() || paused {
            return;
        }
        if self
            .sync_running
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }

        {
            let mut g = self.inner.write().await;
            g.status = "syncing".to_string();
        }
        self.emit_state(app).await;

        let result = self.run_sync_cycle(app, &cfg).await;
        match result {
            Ok(()) => {
                let mut g = self.inner.write().await;
                g.last_synced_at = Some(now_ms());
                g.status = if g.paused {
                    "paused".to_string()
                } else {
                    "idle".to_string()
                };
            }
            Err(err_msg) => {
                {
                    let mut g = self.inner.write().await;
                    g.status = if err_msg == "OFFLINE" {
                        "offline".to_string()
                    } else {
                        "error".to_string()
                    };
                }
                if err_msg != "OFFLINE" {
                    self.push_notification(app, "Sinkronisasi tertunda", &err_msg, "error")
                        .await;
                }
            }
        }

        self.sync_running.store(false, Ordering::SeqCst);
        self.emit_state(app).await;
    }

    async fn run_sync_cycle(&self, app: &AppHandle, cfg: &AppConfig) -> Result<(), String> {
        let route = self.probe_route(Some(app)).await;
        if route.kind == "offline" || route.url.is_empty() {
            return Err("OFFLINE".to_string());
        }

        let manifest_url = format!("{}/api/sync/manifest?path=&hash=0", route.url);
        let resp = self
            .client
            .get(&manifest_url)
            .header("X-Moes-Desktop-Token", &cfg.token)
            .timeout(Duration::from_secs(25))
            .send()
            .await
            .map_err(|e| format!("Gagal ambil manifest: {}", e))?;

        if resp.status().as_u16() == 401 {
            return Err("Token tidak valid. Perbarui token di tab Settings.".to_string());
        }
        if !resp.status().is_success() {
            return Err(format!("Manifest HTTP {}", resp.status().as_u16()));
        }

        let manifest: ManifestResp = resp
            .json()
            .await
            .map_err(|e| format!("Parse manifest gagal: {}", e))?;

        let mut remote_map: HashMap<String, ManifestEntry> = HashMap::new();
        let mut total_files = 0usize;
        let mut total_bytes = 0u64;
        for entry in manifest.entries {
            if is_ignored_rel(&entry.path) {
                continue;
            }
            if !entry.is_dir {
                total_files += 1;
                total_bytes += entry.size;
            }
            remote_map.insert(entry.path.clone(), entry);
        }

        let prev_files = {
            let mut g = self.inner.write().await;
            g.stats = SyncStats {
                total_files,
                total_bytes,
                pending_count: 0,
            };
            g.remote_index = remote_map.values().cloned().collect();
            g.sync_state.files.clone()
        };

        // In Stream (WebDAV) mode: keep remote search index & stats updated and auto-mount virtual drive without downloading files
        if cfg.sync_mode != "mirror" {
            if !Self::is_webdav_mounted() {
                let _ = self.mount_webdav(app).await;
            }
            return Ok(());
        }

        let sync_root = PathBuf::from(&cfg.sync_dir);
        let _ = fs::create_dir_all(&sync_root);

        let local_map = walk_local_dir(&sync_root, "");
        let mut all_paths: HashSet<String> = HashSet::new();
        for k in local_map.keys() {
            all_paths.insert(k.clone());
        }
        for k in remote_map.keys() {
            all_paths.insert(k.clone());
        }

        let mut next_files: HashMap<String, SyncFileRecord> = HashMap::new();

        for rel_path in all_paths {
            if self.inner.read().await.paused {
                break;
            }
            if rel_path.starts_with("_Computers/") {
                continue;
            }

            let loc = local_map.get(&rel_path);
            let rem = remote_map.get(&rel_path);
            let prev = prev_files.get(&rel_path);

            let is_dir = loc.map(|l| l.is_dir).unwrap_or(false)
                || rem.map(|r| r.is_dir).unwrap_or(false);
            if is_dir {
                if rem.is_some() && loc.is_none() {
                    let _ = fs::create_dir_all(rel_to_local(&sync_root, &rel_path));
                } else if loc.is_some() && rem.is_none() && prev.is_none() {
                    self.ensure_remote_dir(&route.url, &cfg.token, &rel_path)
                        .await;
                }
                next_files.insert(
                    rel_path,
                    SyncFileRecord {
                        is_dir: true,
                        ..Default::default()
                    },
                );
                continue;
            }

            let abs_local = rel_to_local(&sync_root, &rel_path);

            match (loc, rem) {
                (Some(l), None) => {
                    if prev.map(|p| !p.is_dir).unwrap_or(false) {
                        let _ = fs::remove_file(&abs_local);
                        self.push_activity(
                            app,
                            &rel_path,
                            l.size,
                            "Deleted",
                            "down",
                            "Removed locally",
                        )
                        .await;
                    } else {
                        match self
                            .upload_file(
                                app,
                                &route.url,
                                &route.kind,
                                &cfg.token,
                                &abs_local,
                                &rel_path,
                                l.size,
                            )
                            .await
                        {
                            Ok(()) => {
                                next_files.insert(
                                    rel_path,
                                    SyncFileRecord {
                                        is_dir: false,
                                        size: l.size,
                                        mtime_ms: l.mtime_ms,
                                        remote_mtime_ms: l.mtime_ms,
                                        etag: String::new(),
                                    },
                                );
                            }
                            Err(e) => {
                                self.push_activity(app, &rel_path, l.size, "Error", "up", &e)
                                    .await;
                            }
                        }
                    }
                }
                (None, Some(r)) => {
                    if prev.map(|p| !p.is_dir).unwrap_or(false) {
                        self.delete_remote(app, &route.url, &cfg.token, &rel_path)
                            .await;
                    } else {
                        match self
                            .download_file(app, &route.url, &cfg.token, &rel_path, &abs_local, r.size)
                            .await
                        {
                            Ok(()) => {
                                let mtime = fs::metadata(&abs_local)
                                    .ok()
                                    .and_then(|m| m.modified().ok())
                                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                                    .map(|d| d.as_millis() as i64)
                                    .unwrap_or(r.mtime_ms);
                                next_files.insert(
                                    rel_path,
                                    SyncFileRecord {
                                        is_dir: false,
                                        size: r.size,
                                        mtime_ms: mtime,
                                        remote_mtime_ms: r.mtime_ms,
                                        etag: r.etag.clone(),
                                    },
                                );
                            }
                            Err(e) => {
                                self.push_activity(app, &rel_path, r.size, "Error", "down", &e)
                                    .await;
                            }
                        }
                    }
                }
                (Some(l), Some(r)) => {
                    let local_changed = match prev {
                        None => true,
                        Some(p) => p.size != l.size || (p.mtime_ms - l.mtime_ms).abs() > 2000,
                    };
                    let remote_changed = match prev {
                        None => true,
                        Some(p) => !p.etag.is_empty() && p.etag != r.etag,
                    };

                    if !local_changed && !remote_changed {
                        if let Some(p) = prev {
                            next_files.insert(rel_path, p.clone());
                        }
                    } else if local_changed && !remote_changed {
                        if self
                            .upload_file(
                                app,
                                &route.url,
                                &route.kind,
                                &cfg.token,
                                &abs_local,
                                &rel_path,
                                l.size,
                            )
                            .await
                            .is_ok()
                        {
                            next_files.insert(
                                rel_path,
                                SyncFileRecord {
                                    is_dir: false,
                                    size: l.size,
                                    mtime_ms: l.mtime_ms,
                                    remote_mtime_ms: l.mtime_ms,
                                    etag: r.etag.clone(),
                                },
                            );
                        }
                    } else if !local_changed && remote_changed {
                        if self
                            .download_file(app, &route.url, &cfg.token, &rel_path, &abs_local, r.size)
                            .await
                            .is_ok()
                        {
                            let mtime = fs::metadata(&abs_local)
                                .ok()
                                .and_then(|m| m.modified().ok())
                                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                                .map(|d| d.as_millis() as i64)
                                .unwrap_or(r.mtime_ms);
                            next_files.insert(
                                rel_path,
                                SyncFileRecord {
                                    is_dir: false,
                                    size: r.size,
                                    mtime_ms: mtime,
                                    remote_mtime_ms: r.mtime_ms,
                                    etag: r.etag.clone(),
                                },
                            );
                        }
                    } else if l.size == r.size && (l.mtime_ms - r.mtime_ms).abs() <= 3000 {
                        next_files.insert(
                            rel_path,
                            SyncFileRecord {
                                is_dir: false,
                                size: l.size,
                                mtime_ms: l.mtime_ms,
                                remote_mtime_ms: r.mtime_ms,
                                etag: r.etag.clone(),
                            },
                        );
                    } else {
                        let conflict_rel = format_conflict_name(&rel_path);
                        let conflict_abs = rel_to_local(&sync_root, &conflict_rel);
                        let _ = fs::copy(&abs_local, &conflict_abs);
                        let _ = self
                            .download_file(app, &route.url, &cfg.token, &rel_path, &abs_local, r.size)
                            .await;
                        let _ = self
                            .upload_file(
                                app,
                                &route.url,
                                &route.kind,
                                &cfg.token,
                                &conflict_abs,
                                &conflict_rel,
                                l.size,
                            )
                            .await;
                        self.push_notification(
                            app,
                            "Konflik file diamankan",
                            &format!("Salinan lokal disimpan sebagai {}", conflict_rel),
                            "warn",
                        )
                        .await;
                        next_files.insert(
                            rel_path,
                            SyncFileRecord {
                                is_dir: false,
                                size: r.size,
                                mtime_ms: r.mtime_ms,
                                remote_mtime_ms: r.mtime_ms,
                                etag: r.etag.clone(),
                            },
                        );
                    }
                }
                (None, None) => {}
            }
        }

        // Backup extra folders to _Computers/<host>/<folder>/
        let host_tag: String = hostname::get()
            .ok()
            .and_then(|h| h.into_string().ok())
            .unwrap_or_else(|| "PC".to_string())
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                    c
                } else {
                    '_'
                }
            })
            .collect();

        for extra_dir in &cfg.extra_folders {
            let p = PathBuf::from(extra_dir);
            if !p.exists() || self.inner.read().await.paused {
                continue;
            }
            let folder_name = p
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("Backup")
                .to_string();
            let prefix = format!("_Computers/{}/{}", host_tag, folder_name);
            let extra_map = walk_local_dir(&p, &prefix);
            for (rpath, item) in extra_map {
                if item.is_dir || self.inner.read().await.paused {
                    continue;
                }
                let need_up = match remote_map.get(&rpath) {
                    None => true,
                    Some(r) => r.size != item.size || r.mtime_ms + 2000 < item.mtime_ms,
                };
                if need_up {
                    let _ = self
                        .upload_file(
                            app,
                            &route.url,
                            &route.kind,
                            &cfg.token,
                            &item.abs_path,
                            &rpath,
                            item.size,
                        )
                        .await;
                }
            }
        }

        {
            let mut g = self.inner.write().await;
            g.sync_state = SyncState { files: next_files };
            save_sync_state(&g.sync_state);
        }

        Ok(())
    }

    pub fn is_webdav_mounted() -> bool {
        #[cfg(target_os = "macos")]
        {
            return Path::new("/Volumes/dav").exists();
        }
        #[cfg(target_os = "windows")]
        {
            return Path::new("M:\\").exists();
        }
        #[cfg(not(any(target_os = "macos", target_os = "windows")))]
        {
            false
        }
    }

    pub fn webdav_mount_root() -> Option<PathBuf> {
        #[cfg(target_os = "macos")]
        {
            return Some(PathBuf::from("/Volumes/dav"));
        }
        #[cfg(target_os = "windows")]
        {
            return Some(PathBuf::from("M:\\"));
        }
        #[cfg(not(any(target_os = "macos", target_os = "windows")))]
        {
            None
        }
    }

    pub async fn mount_webdav(&self, app: &AppHandle) -> MountResult {
        let route = {
            let cur = self.inner.read().await.route.clone();
            if cur.url.is_empty() {
                self.probe_route(Some(app)).await
            } else {
                cur
            }
        };
        self.mount_webdav_with_route(app, route).await
    }

    pub async fn mount_webdav_with_route(&self, app: &AppHandle, route: RouteInfo) -> MountResult {
        let token = self.inner.read().await.config.token.clone();
        if token.is_empty() {
            return MountResult {
                ok: false,
                mount_path: None,
                route_label: None,
                error: Some("Masukkan Desktop Token terlebih dahulu di Settings.".into()),
            };
        }

        if route.url.is_empty() {
            return MountResult {
                ok: false,
                mount_path: None,
                route_label: None,
                error: Some("NAS tidak terjangkau lewat LAN, Tailscale, maupun Online.".into()),
            };
        }

        let dav_base = format!("{}/dav/", route.url.trim_end_matches('/'));

        #[cfg(target_os = "macos")]
        {
            let parsed = match url::Url::parse(&dav_base) {
                Ok(u) => u,
                Err(e) => {
                    return MountResult {
                        ok: false,
                        mount_path: None,
                        route_label: None,
                        error: Some(format!("URL WebDAV tidak valid: {}", e)),
                    }
                }
            };
            let host_port = match parsed.port() {
                Some(p) => format!("{}:{}", parsed.host_str().unwrap_or(""), p),
                None => parsed.host_str().unwrap_or("").to_string(),
            };
            let auth_url = format!(
                "{}://moes:{}@{}/dav/",
                parsed.scheme(),
                urlencoding::encode(&token),
                host_port
            );
            let out = std::process::Command::new("osascript")
                .args(["-e", &format!("mount volume \"{}\"", auth_url)])
                .output();
            return match out {
                Ok(o) if o.status.success() => {
                    self.push_notification(
                        app,
                        "Stream Drive terpasang",
                        &format!("WebDAV Moes Drive aktif di Finder ({})", route.label),
                        "info",
                    )
                    .await;
                    MountResult {
                        ok: true,
                        mount_path: Some("/Volumes/dav".into()),
                        route_label: Some(route.label),
                        error: None,
                    }
                }
                Ok(o) => MountResult {
                    ok: false,
                    mount_path: None,
                    route_label: None,
                    error: Some(String::from_utf8_lossy(&o.stderr).trim().to_string()),
                },
                Err(e) => MountResult {
                    ok: false,
                    mount_path: None,
                    route_label: None,
                    error: Some(e.to_string()),
                },
            };
        }

        #[cfg(target_os = "windows")]
        {
            let out = std::process::Command::new("net")
                .args(["use", "M:", &dav_base, "/user:moes", &token, "/persistent:no"])
                .output();
            return match out {
                Ok(o) if o.status.success() => {
                    self.push_notification(
                        app,
                        "Stream Drive terpasang",
                        &format!("Drive M: aktif di Windows Explorer ({})", route.label),
                        "info",
                    )
                    .await;
                    MountResult {
                        ok: true,
                        mount_path: Some("M:\\".into()),
                        route_label: Some(route.label),
                        error: None,
                    }
                }
                Ok(o) => MountResult {
                    ok: false,
                    mount_path: None,
                    route_label: None,
                    error: Some(String::from_utf8_lossy(&o.stderr).trim().to_string()),
                },
                Err(e) => MountResult {
                    ok: false,
                    mount_path: None,
                    route_label: None,
                    error: Some(e.to_string()),
                },
            };
        }

        #[cfg(not(any(target_os = "macos", target_os = "windows")))]
        {
            MountResult {
                ok: false,
                mount_path: None,
                route_label: Some(route.label),
                error: Some(format!("URL WebDAV: {}", dav_base)),
            }
        }
    }

    pub async fn unmount_webdav(&self) -> MountResult {
        #[cfg(target_os = "macos")]
        {
            let ok = std::process::Command::new("umount")
                .arg("/Volumes/dav")
                .status()
                .map(|s| s.success())
                .unwrap_or(false);
            return MountResult {
                ok,
                mount_path: None,
                route_label: None,
                error: if ok {
                    None
                } else {
                    Some("Gagal melepas /Volumes/dav".into())
                },
            };
        }

        #[cfg(target_os = "windows")]
        {
            let ok = std::process::Command::new("net")
                .args(["use", "M:", "/delete", "/y"])
                .status()
                .map(|s| s.success())
                .unwrap_or(false);
            return MountResult {
                ok,
                mount_path: None,
                route_label: None,
                error: if ok {
                    None
                } else {
                    Some("Gagal melepas Drive M:".into())
                },
            };
        }

        #[cfg(not(any(target_os = "macos", target_os = "windows")))]
        {
            MountResult {
                ok: false,
                mount_path: None,
                route_label: None,
                error: Some("Tidak didukung di OS ini.".into()),
            }
        }
    }
}

pub fn start_background_tasks(engine: Arc<SyncEngine>, app: AppHandle) {
    // 1) Initial probe + periodic route & sync loop
    let eng_loop = engine.clone();
    let app_loop = app.clone();
    tauri::async_runtime::spawn(async move {
        eng_loop.probe_route(Some(&app_loop)).await;
        eng_loop.sync_now(&app_loop).await;

        let mut tick: u64 = 0;
        let mut interval = tokio::time::interval(Duration::from_secs(10));
        loop {
            interval.tick().await;
            tick += 1;
            if tick % 2 == 0 {
                eng_loop.probe_route(Some(&app_loop)).await;
            }
            if tick % 3 == 0 {
                eng_loop.sync_now(&app_loop).await;
            }
        }
    });

    // 2) Native filesystem watcher (FSEvents on macOS / ReadDirectoryChangesW on Windows)
    let eng_watch = engine.clone();
    let app_watch = app.clone();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        let Ok(rt) = rt else { return };
        let sync_dir = rt.block_on(async { eng_watch.get_config().await.sync_dir });
        let _ = fs::create_dir_all(&sync_dir);

        let (tx, rx) = std::sync::mpsc::channel();
        let Ok(mut watcher) = RecommendedWatcher::new(tx, NotifyConfig::default()) else {
            return;
        };
        if watcher
            .watch(Path::new(&sync_dir), RecursiveMode::Recursive)
            .is_err()
        {
            return;
        }

        let mut last_trigger = Instant::now() - Duration::from_secs(10);
        for res in rx {
            if res.is_ok() && last_trigger.elapsed() >= Duration::from_secs(3) {
                last_trigger = Instant::now();
                let eng = eng_watch.clone();
                let ah = app_watch.clone();
                tauri::async_runtime::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(1200)).await;
                    eng.sync_now(&ah).await;
                });
            }
        }
    });
}
