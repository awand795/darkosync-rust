# DarkoSync Rust Backend (Isolated Local Sandbox)

Project rewrite bertahap backend DarkoSync menggunakan **Rust (`axum` + `tokio` + `sqlx` + `redis`)**, terpisah penuh dari repo Java Spring Boot dan **tidak menyentuh server production**.

## Isolasi Lokal
- **Backend Rust**: `http://localhost:5301` (`darkosync-rust-backend`)
- **PostgreSQL Lokal**: `127.0.0.1:5433` (`darkosync-rust-postgres`)
- **Redis Lokal**: `127.0.0.1:6380` (`darkosync-rust-redis`)
- **`APP_SCHEDULING_ENABLED=false`**: Semua cron/scheduler & background listener nonaktif secara default.

## Cara Menjalankan
```powershell
docker compose up -d --build
curl http://localhost:5301/api/health
```

## Roadmap Rewrite Bertahap
1. **Tahap 1 (Selesai — Kerangka Awal)**: Healthcheck (`GET /api/health`), Metadata Connections CRUD (`GET/POST/DELETE /api/connections`), Postgres & Redis lokal terisolasi.
2. **Tahap 2**: S3 Gallery + Base64 API (`/api/s3/...`), System Monitor, Telegram Sender + Rate Limiter + Redis Queue.
3. **Tahap 3**: API Builder, API Scheduler, Webhooks + Ginee Enrichment Worker.
4. **Tahap 4**: Multi-DB Engine (Query Workspace, Data Compare, Schema Compare, DWH, Excel/PDF).
