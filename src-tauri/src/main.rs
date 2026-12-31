#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod config;
mod sync;

use config::{AppSnapshot, ConfigPatch};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use sync::{start_background_tasks, MountResult, SearchHit, SyncEngine, TestConnResult};
use tauri::menu::{Menu, MenuItem, PredefinedMenuItem};
use tauri::tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent};
use tauri::{AppHandle, Manager, State, WindowEvent};
use tauri_plugin_autostart::{MacosLauncher, ManagerExt};
use tauri_plugin_dialog::DialogExt;
use tauri_plugin_opener::OpenerExt;

struct AppState {
    engine: Arc<SyncEngine>,
}

fn show_main_window(app: &AppHandle) {
    if let Some(win) = app.get_webview_window("main") {
        let _ = win.show();
        let _ = win.unminimize();
        let _ = win.set_focus();
    }
}

#[tauri::command]
async fn get_state(state: State<'_, AppState>) -> Result<AppSnapshot, String> {
    Ok(state.engine.snapshot().await)
}

#[tauri::command]
async fn save_config(
    app: AppHandle,
    state: State<'_, AppState>,
    patch: ConfigPatch,
) -> Result<AppSnapshot, String> {
    if let Some(enabled) = patch.launch_at_login {
        let autolaunch = app.autolaunch();
        if enabled {
            let _ = autolaunch.enable();
        } else {
            let _ = autolaunch.disable();
        }
    }
    let snap = state.engine.apply_config_patch(patch, &app).await;
    let eng = state.engine.clone();
    let ah = app.clone();
    tauri::async_runtime::spawn(async move {
        eng.sync_now(&ah).await;
    });
    Ok(snap)
}

#[tauri::command]
async fn test_connection(
    state: State<'_, AppState>,
    token: Option<String>,
    lan_url: String,
    tailscale_url: String,
    online_url: String,
) -> Result<TestConnResult, String> {
    Ok(state
        .engine
        .test_connection(token, lan_url, tailscale_url, online_url)
        .await)
}

#[tauri::command]
async fn sync_now(app: AppHandle, state: State<'_, AppState>) -> Result<(), String> {
    let eng = state.engine.clone();
    tauri::async_runtime::spawn(async move {
        eng.sync_now(&app).await;
    });
    Ok(())
}

#[tauri::command]
async fn toggle_pause(app: AppHandle, state: State<'_, AppState>) -> Result<AppSnapshot, String> {
    let snap = state.engine.toggle_pause(&app).await;
    if !snap.paused {
        let eng = state.engine.clone();
        let ah = app.clone();
        tauri::async_runtime::spawn(async move {
            eng.sync_now(&ah).await;
        });
    }
    Ok(snap)
}

#[tauri::command]
async fn open_drive_folder(app: AppHandle, state: State<'_, AppState>) -> Result<(), String> {
    let cfg = state.engine.get_config().await;
    if cfg.sync_mode == "stream" {
        if !SyncEngine::is_webdav_mounted() {
            let res = state.engine.mount_webdav(&app).await;
            if !res.ok {
                return Err(res.error.unwrap_or_else(|| "Gagal mount Stream Drive".into()));
            }
        }
        if let Some(root) = SyncEngine::webdav_mount_root() {
            return app
                .opener()
                .open_path(root.to_string_lossy().to_string(), None::<&str>)
                .map_err(|e| e.to_string());
        }
    }
    let _ = fs::create_dir_all(&cfg.sync_dir);
    app.opener()
        .open_path(cfg.sync_dir, None::<&str>)
        .map_err(|e| e.to_string())
}

#[tauri::command]
async fn open_path(
    app: AppHandle,
    state: State<'_, AppState>,
    rel_path: String,
) -> Result<bool, String> {
    let cfg = state.engine.get_config().await;
    let base = if cfg.sync_mode == "stream" {
        SyncEngine::webdav_mount_root().unwrap_or_else(|| PathBuf::from(&cfg.sync_dir))
    } else {
        PathBuf::from(&cfg.sync_dir)
    };
    let mut full = base;
    for seg in rel_path.split('/').filter(|s| !s.is_empty()) {
        full.push(seg);
    }
    if full.exists() {
        let _ = app.opener().reveal_item_in_dir(full);
        return Ok(true);
    }
    Ok(false)
}

#[tauri::command]
async fn choose_folder(app: AppHandle) -> Result<Option<String>, String> {
    let folder = app.dialog().file().blocking_pick_folder();
    Ok(folder.and_then(|p| p.into_path().ok()).map(|p| p.to_string_lossy().to_string()))
}

#[tauri::command]
async fn add_extra_folder(
    app: AppHandle,
    state: State<'_, AppState>,
) -> Result<AppSnapshot, String> {
    let folder = app.dialog().file().blocking_pick_folder();
    if let Some(path) = folder.and_then(|p| p.into_path().ok()) {
        let dir = path.to_string_lossy().to_string();
        let mut list = state.engine.get_config().await.extra_folders;
        if !list.contains(&dir) {
            list.push(dir);
        }
        return Ok(state
            .engine
            .apply_config_patch(
                ConfigPatch {
                    extra_folders: Some(list),
                    ..Default::default()
                },
                &app,
            )
            .await);
    }
    Ok(state.engine.snapshot().await)
}

#[tauri::command]
async fn remove_extra_folder(
    app: AppHandle,
    state: State<'_, AppState>,
    folder_path: String,
) -> Result<AppSnapshot, String> {
    let list: Vec<String> = state
        .engine
        .get_config()
        .await
        .extra_folders
        .into_iter()
        .filter(|p| p != &folder_path)
        .collect();
    Ok(state
        .engine
        .apply_config_patch(
            ConfigPatch {
                extra_folders: Some(list),
                ..Default::default()
            },
            &app,
        )
        .await)
}

#[tauri::command]
async fn mount_webdav(app: AppHandle, state: State<'_, AppState>) -> Result<MountResult, String> {
    let res = state.engine.mount_webdav(&app).await;
    if res.ok {
        if let Some(ref mp) = res.mount_path {
            let _ = app.opener().open_path(mp, None::<&str>);
        }
    }
    Ok(res)
}

#[tauri::command]
async fn unmount_webdav(state: State<'_, AppState>) -> Result<MountResult, String> {
    Ok(state.engine.unmount_webdav().await)
}

#[tauri::command]
async fn reprobe_route(app: AppHandle, state: State<'_, AppState>) -> Result<(), String> {
    state.engine.probe_route(Some(&app)).await;
    Ok(())
}

#[tauri::command]
async fn open_external(app: AppHandle, url: String) -> Result<(), String> {
    app.opener()
        .open_url(url, None::<&str>)
        .map_err(|e| e.to_string())
}

#[tauri::command]
async fn clear_notifications(
    app: AppHandle,
    state: State<'_, AppState>,
) -> Result<AppSnapshot, String> {
    Ok(state.engine.clear_notifications(&app).await)
}

#[tauri::command]
async fn search_files(state: State<'_, AppState>, query: String) -> Result<Vec<SearchHit>, String> {
    Ok(state.engine.search_files(&query).await)
}

fn main() {
    let engine = SyncEngine::new();
    let eng_setup = engine.clone();

    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_autostart::init(
            MacosLauncher::LaunchAgent,
            Some(vec!["--hidden"]),
        ))
        .manage(AppState { engine })
        .setup(move |app| {
            let open_item = MenuItem::with_id(app, "open", "Buka Moes Drive", true, None::<&str>)?;
            let folder_item =
                MenuItem::with_id(app, "folder", "Buka Folder Moes Drive", true, None::<&str>)?;
            let dav_item = MenuItem::with_id(
                app,
                "webdav",
                "Mount Stream Drive (WebDAV)",
                true,
                None::<&str>,
            )?;
            let sep1 = PredefinedMenuItem::separator(app)?;
            let sync_item =
                MenuItem::with_id(app, "sync", "Sinkronkan Sekarang", true, None::<&str>)?;
            let pause_item = MenuItem::with_id(
                app,
                "pause",
                "Jeda / Lanjutkan Sinkronisasi",
                true,
                None::<&str>,
            )?;
            let route_item = MenuItem::with_id(
                app,
                "route",
                "Cek Ulang Jalur LAN/Online",
                true,
                None::<&str>,
            )?;
            let sep2 = PredefinedMenuItem::separator(app)?;
            let quit_item =
                MenuItem::with_id(app, "quit", "Keluar dari Moes Drive", true, None::<&str>)?;

            let menu = Menu::with_items(
                app,
                &[
                    &open_item,
                    &folder_item,
                    &dav_item,
                    &sep1,
                    &sync_item,
                    &pause_item,
                    &route_item,
                    &sep2,
                    &quit_item,
                ],
            )?;

            let eng_menu = eng_setup.clone();
            let mut tray_builder = TrayIconBuilder::new()
                .menu(&menu)
                .tooltip("Moes Drive — Pure Rust Hybrid Sync")
                .on_menu_event(move |app, event| match event.id.as_ref() {
                    "open" => show_main_window(app),
                    "folder" => {
                        let eng = eng_menu.clone();
                        let ah = app.clone();
                        tauri::async_runtime::spawn(async move {
                            let cfg = eng.get_config().await;
                            if cfg.sync_mode == "stream" {
                                if !SyncEngine::is_webdav_mounted() {
                                    let _ = eng.mount_webdav(&ah).await;
                                }
                                if let Some(root) = SyncEngine::webdav_mount_root() {
                                    let _ = ah.opener().open_path(root.to_string_lossy().to_string(), None::<&str>);
                                    return;
                                }
                            }
                            let _ = fs::create_dir_all(&cfg.sync_dir);
                            let _ = ah.opener().open_path(cfg.sync_dir, None::<&str>);
                        });
                    }
                    "webdav" => {
                        let eng = eng_menu.clone();
                        let ah = app.clone();
                        tauri::async_runtime::spawn(async move {
                            let res = eng.mount_webdav(&ah).await;
                            if res.ok {
                                if let Some(mp) = res.mount_path {
                                    let _ = ah.opener().open_path(mp, None::<&str>);
                                }
                            }
                        });
                    }
                    "sync" => {
                        let eng = eng_menu.clone();
                        let ah = app.clone();
                        tauri::async_runtime::spawn(async move {
                            eng.sync_now(&ah).await;
                        });
                    }
                    "pause" => {
                        let eng = eng_menu.clone();
                        let ah = app.clone();
                        tauri::async_runtime::spawn(async move {
                            eng.toggle_pause(&ah).await;
                        });
                    }
                    "route" => {
                        let eng = eng_menu.clone();
                        let ah = app.clone();
                        tauri::async_runtime::spawn(async move {
                            eng.probe_route(Some(&ah)).await;
                        });
                    }
                    "quit" => {
                        app.exit(0);
                    }
                    _ => {}
                })
                .on_tray_icon_event(|tray, event| {
                    if let TrayIconEvent::Click {
                        button: MouseButton::Left,
                        button_state: MouseButtonState::Up,
                        ..
                    } = event
                    {
                        show_main_window(tray.app_handle());
                    }
                });

            if let Some(icon) = app.default_window_icon() {
                tray_builder = tray_builder.icon(icon.clone());
            }
            let _tray = tray_builder.build(app)?;

            start_background_tasks(eng_setup, app.handle().clone());
            Ok(())
        })
        .on_window_event(|window, event| {
            if let WindowEvent::CloseRequested { api, .. } = event {
                api.prevent_close();
                let _ = window.hide();
            }
        })
        .invoke_handler(tauri::generate_handler![
            get_state,
            save_config,
            test_connection,
            sync_now,
            toggle_pause,
            open_drive_folder,
            open_path,
            choose_folder,
            add_extra_folder,
            remove_extra_folder,
            mount_webdav,
            unmount_webdav,
            reprobe_route,
            open_external,
            clear_notifications,
            search_files
        ])
        .run(tauri::generate_context!())
        .expect("error while running Moes Drive");
}
