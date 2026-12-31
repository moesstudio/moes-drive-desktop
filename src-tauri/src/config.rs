use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AppConfig {
    #[serde(default)]
    pub token: String,
    #[serde(default = "default_lan_url")]
    pub lan_url: String,
    #[serde(default)]
    pub tailscale_url: String,
    #[serde(default = "default_online_url")]
    pub online_url: String,
    #[serde(default = "default_sync_dir")]
    pub sync_dir: String,
    #[serde(default = "default_sync_mode")]
    pub sync_mode: String,
    #[serde(default)]
    pub extra_folders: Vec<String>,
    #[serde(default)]
    pub bandwidth_limit_kbps: u64,
    #[serde(default = "default_true")]
    pub launch_at_login: bool,
    #[serde(default = "default_user_name")]
    pub user_name: String,
}

fn default_lan_url() -> String {
    "http://10.0.0.4:1417".to_string()
}

fn default_online_url() -> String {
    "https://drive.moestech.my.id".to_string()
}

fn default_sync_dir() -> String {
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("Moes Drive")
        .to_string_lossy()
        .to_string()
}

fn default_sync_mode() -> String {
    "mirror".to_string()
}

fn default_true() -> bool {
    true
}

fn default_user_name() -> String {
    std::env::var("USER")
        .or_else(|_| std::env::var("USERNAME"))
        .unwrap_or_else(|_| "Moes".to_string())
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            token: String::new(),
            lan_url: default_lan_url(),
            tailscale_url: String::new(),
            online_url: default_online_url(),
            sync_dir: default_sync_dir(),
            sync_mode: default_sync_mode(),
            extra_folders: Vec::new(),
            bandwidth_limit_kbps: 0,
            launch_at_login: true,
            user_name: default_user_name(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ConfigPatch {
    pub token: Option<String>,
    pub lan_url: Option<String>,
    pub tailscale_url: Option<String>,
    pub online_url: Option<String>,
    pub sync_dir: Option<String>,
    pub sync_mode: Option<String>,
    pub extra_folders: Option<Vec<String>>,
    pub bandwidth_limit_kbps: Option<u64>,
    pub launch_at_login: Option<bool>,
    pub user_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PublicConfig {
    pub lan_url: String,
    pub tailscale_url: String,
    pub online_url: String,
    pub sync_dir: String,
    pub sync_mode: String,
    pub extra_folders: Vec<String>,
    pub bandwidth_limit_kbps: u64,
    pub launch_at_login: bool,
    pub user_name: String,
    pub has_token: bool,
    pub token_preview: String,
}

impl From<&AppConfig> for PublicConfig {
    fn from(c: &AppConfig) -> Self {
        let preview = if c.token.len() > 12 {
            format!("{}...{}", &c.token[..7], &c.token[c.token.len() - 4..])
        } else if !c.token.is_empty() {
            "***".to_string()
        } else {
            String::new()
        };
        Self {
            lan_url: c.lan_url.clone(),
            tailscale_url: c.tailscale_url.clone(),
            online_url: c.online_url.clone(),
            sync_dir: c.sync_dir.clone(),
            sync_mode: c.sync_mode.clone(),
            extra_folders: c.extra_folders.clone(),
            bandwidth_limit_kbps: c.bandwidth_limit_kbps,
            launch_at_login: c.launch_at_login,
            user_name: c.user_name.clone(),
            has_token: !c.token.is_empty(),
            token_preview: preview,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SyncFileRecord {
    pub is_dir: bool,
    pub size: u64,
    pub mtime_ms: i64,
    pub remote_mtime_ms: i64,
    pub etag: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SyncState {
    #[serde(default)]
    pub files: HashMap<String, SyncFileRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RouteInfo {
    pub kind: String,
    pub label: String,
    pub url: String,
    pub latency_ms: Option<u64>,
    pub last_checked: Option<i64>,
}

impl Default for RouteInfo {
    fn default() -> Self {
        Self {
            kind: "offline".to_string(),
            label: "Offline".to_string(),
            url: String::new(),
            latency_ms: None,
            last_checked: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityItem {
    pub id: String,
    pub name: String,
    pub path: String,
    pub size: u64,
    pub action: String,
    pub direction: String,
    pub status: String,
    pub route_kind: String,
    pub ts: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NotificationItem {
    pub id: String,
    pub title: String,
    pub detail: String,
    pub level: String,
    pub ts: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SyncStats {
    pub total_files: usize,
    pub total_bytes: u64,
    pub pending_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AppSnapshot {
    pub config: PublicConfig,
    pub route: RouteInfo,
    pub status: String,
    pub paused: bool,
    pub last_synced_at: Option<i64>,
    pub activities: Vec<ActivityItem>,
    pub notifications: Vec<NotificationItem>,
    pub stats: SyncStats,
    pub platform: String,
}

pub fn app_data_dir() -> PathBuf {
    let base = dirs::config_dir().unwrap_or_else(|| PathBuf::from("."));
    base.join("MoesDrive")
}

pub fn load_config() -> AppConfig {
    let path = app_data_dir().join("config.json");
    if let Ok(raw) = fs::read_to_string(&path) {
        if let Ok(cfg) = serde_json::from_str::<AppConfig>(&raw) {
            return cfg;
        }
    }
    AppConfig::default()
}

pub fn save_config(cfg: &AppConfig) {
    let dir = app_data_dir();
    let _ = fs::create_dir_all(&dir);
    if let Ok(json) = serde_json::to_string_pretty(cfg) {
        let _ = fs::write(dir.join("config.json"), json);
    }
}

pub fn load_sync_state() -> SyncState {
    let path = app_data_dir().join("sync-state.json");
    if let Ok(raw) = fs::read_to_string(&path) {
        if let Ok(st) = serde_json::from_str::<SyncState>(&raw) {
            return st;
        }
    }
    SyncState::default()
}

pub fn save_sync_state(st: &SyncState) {
    let dir = app_data_dir();
    let _ = fs::create_dir_all(&dir);
    if let Ok(json) = serde_json::to_string_pretty(st) {
        let _ = fs::write(dir.join("sync-state.json"), json);
    }
}
