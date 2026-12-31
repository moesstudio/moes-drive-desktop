# Moes Drive Desktop (Pure Rust)

Aplikasi desktop native **Pure Rust (Tauri v2)** untuk **Moes Drive** (macOS & Windows), dirancang seperti Google Drive for Desktop dengan ukuran sangat ringan (~6–10 MB) dan pemakaian RAM rendah.

## Fitur Utama
- **Hybrid Smart Routing (Auto Failover):** otomatis memilih jalur tercepat `LAN Lokal -> Tailscale VPN -> Cloud Online` lewat `/api/sync/ping`.
- **Two-Way Mirror Sync:** sinkronisasi real-time dua arah antara folder lokal (`~/Moes Drive`) dan NAS, termasuk salinan aman saat konflik, hapus aman ke Trash NAS, serta backup folder tambahan komputer ke `_Computers/<hostname>/`.
- **Chunked Upload Otomatis:** file besar (>50 MB di jalur Online) dipecah otomatis per 20 MB + verifikasi SHA-256 agar bebas batas 100 MB Cloudflare.
- **Stream Drive (WebDAV):** 1-klik mount virtual drive ke Finder (macOS) atau Drive `M:` (Windows Explorer).
- **Menu Bar / System Tray Native + Launch at Login:** selalu standby di background dengan status & jalur aktif real-time.

## Unduh Installer
Buka halaman **Releases** di repo ini untuk mengunduh:
- **macOS (Apple Silicon & Intel Universal):** `.dmg`
- **Windows (x64):** `-setup.exe`
