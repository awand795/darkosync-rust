# Panduan Cutover DarkoSync Rust Backend & Rollback ke Spring Boot

Dokumen ini ditujukan untuk agent/operator yang akan melakukan cutover backend produksi dari **Java Spring Boot (`darkosync-backend`)** ke **Rust (`darkosync-backend-rust`)** di luar jam sibuk, serta langkah **rollback instan** ke Spring Boot jika ada kendala.

---

## 1. Informasi Server & Artefak

- **Host SSH:** `awanda@94.237.69.119` (port `8822`)
- **SSH Private Key (lokal Windows):** `C:\Users\awand\.ssh\awanda.pem` (salinan berizin ketat dari `C:\Users\awand\Downloads\awanda.pem`)
- **Direktori Stack Aktif di Server:** `/home/awanda/darkosync`
- **Image Rust di Docker Hub:** `awandadarkotech/darkosync-backend-rust:latest`
- **Image Spring Boot di Docker Hub (untuk rollback):** `awandadarkotech/darkosync-backend:latest`
- **Frontend:** Tetap menggunakan container `darkosync-frontend` (`awandadarkotech/darkosync-frontend:latest`, port `5173` & `5175`)
- **Redis Eksisting:** `darkosync-redis` di `127.0.0.1:6380` (dengan `REDIS_PASSWORD` dari `/home/awanda/darkosync/.env`)
- **Metadata DB:** PostgreSQL di `127.0.0.1:8832`, database `data_setting_sync`
- **Kafka & Debezium (native di host):** `127.0.0.1:9092` & `http://127.0.0.1:8083`

> [!CAUTION]
> **Aturan Keselamatan Wajib:**
> 1. **JANGAN** menjalankan `darkosync-backend` (Spring Boot) dan `darkosync-backend-rust` (Rust) secara bersamaan dengan `APP_SCHEDULING_ENABLED=true` — keduanya akan melakukan double-polling `getUpdates` ke Telegram Bot API (`409 Conflict`) dan menjalankan cron ganda.
> 2. **JANGAN** menghapus container `darkosync-backend` secara permanen (`docker rm`) saat cutover — cukup `docker stop darkosync-backend` agar rollback bisa dilakukan dalam hitungan detik.
> 3. **JANGAN** menjalankan `docker compose down -v` atau menghapus volume database, Kafka, Debezium, ClickHouse, maupun `darkosync-redis`.

---

## 2. Pre-Flight Check Sebelum Cutover

Jalankan pengecekan berikut di server sebelum menghentikan Spring Boot:

```bash
ssh -i "$HOME/.ssh/awanda.pem" -p 8822 awanda@94.237.69.119 "
  cd /home/awanda/darkosync
  docker ps --format 'table {{.Names}}\t{{.Status}}'
  curl -fsS http://127.0.0.1:8081/api/health
  echo ''
  curl -fsS http://127.0.0.1:8083/connectors | head -c 300
  echo ''
"
```

Pastikan:
- `darkosync-backend`, `darkosync-frontend`, dan `darkosync-redis` berstatus `Up`.
- Debezium (`127.0.0.1:8083/connectors`) merespons `200 OK`.

---

## 3. Langkah Cutover ke Rust (`darkosync-backend-rust`)

### Opsi A — Manual Terkontrol (Disarankan)

1. **Pull image Rust terbaru & copy `docker-compose.prod.yml` ke server** (misal ke `/home/awanda/darkosync/docker-compose.rust.yml`):
   ```bash
   scp -i "$HOME/.ssh/awanda.pem" -P 8822 \
     "D:/my-project/Project Backendless/darkosync-rust/docker-compose.prod.yml" \
     awanda@94.237.69.119:/home/awanda/darkosync/docker-compose.rust.yml
   ```

2. **Di server, pull image Rust, stop Spring Boot (non-destruktif), dan jalankan Rust dengan `.env` produksi:**
   ```bash
   ssh -i "$HOME/.ssh/awanda.pem" -p 8822 awanda@94.237.69.119 "
     set -e
     cd /home/awanda/darkosync
     docker pull awandadarkotech/darkosync-backend-rust:latest
     docker stop darkosync-backend
     docker compose --env-file .env -f docker-compose.rust.yml up -d
   "
   ```

3. **Tunggu 5–10 detik lalu cek healthcheck:**
   ```bash
   ssh -i "$HOME/.ssh/awanda.pem" -p 8822 awanda@94.237.69.119 "
     curl -fsS http://127.0.0.1:8081/api/health
     echo ''
     docker logs darkosync-backend-rust --tail 40
   "
   ```
   Output `/api/health` yang diharapkan:
   `{"status":"UP","engine":"darkosync-rust (axum)","schedulingEnabled":true,"dbConnected":true,"redisConnected":true}`

### Opsi B — Menggunakan Script Otomatis (`scripts/cutover-rust.sh`)

Script `scripts/cutover-rust.sh` sudah tersedia di repo `darkosync-rust` (otomatis auto-rollback ke `darkosync-backend` jika healthcheck port `8081` gagal dalam 60 detik):
```bash
COMPOSE_FILE=/home/awanda/darkosync/docker-compose.rust.yml \
  docker compose --env-file /home/awanda/darkosync/.env -f /home/awanda/darkosync/docker-compose.rust.yml pull backend
```
*(Jika menjalankan `cutover-rust.sh`, pastikan `--env-file /home/awanda/darkosync/.env` dimuat atau export `.env` terlebih dahulu: `set -a; source /home/awanda/darkosync/.env; set +a`.)*

---

## 4. Checklist Verifikasi Pasca-Cutover

Setelah `darkosync-backend-rust` berstatus `UP`, verifikasi semua service berikut:

1. **Log Startup & Background Workers:**
   ```bash
   docker logs darkosync-backend-rust --tail 100
   ```
   Pastikan muncul:
   - `Connected to local PostgreSQL metadata DB`
   - `Starting background schedulers & Redis queue workers...`
   - Tidak ada error panic, koneksi DB refused, atau Redis auth failure.

2. **DWH & Debezium:**
   ```bash
   curl -fsS http://127.0.0.1:8081/api/dwh/pipelines | head -c 500
   curl -fsS http://127.0.0.1:8081/api/dwh/replication-slots | head -c 500
   ```

3. **Telegram Bots & Contacts:**
   ```bash
   curl -fsS http://127.0.0.1:8081/api/telegram/bots | head -c 500
   curl -fsS http://127.0.0.1:8081/api/telegram/schedules | head -c 500
   ```
   Pastikan bot yang `is_polling_active = true` langsung aktif polling dan kirim test manual jika perlu.

4. **Frontend UI (`http://94.237.69.119:5173`):**
   - Buka menu **Warehouse (DWH)**, **Telegram**, **API Builder**, **S3 Gallery**, **Query Workspace**, **Consolidation**, dan **Scheduler** — pastikan semua data tampil normal tanpa error 500/502.

---

## 5. Rollback Darurat ke Spring Boot (Instan)

Script `/home/awanda/darkosync/rollback-spring.sh` **sudah terpasang langsung di server** (`chmod +x`). Jika ada fitur kritis yang gagal atau service tidak berjalan normal, agent di rumah tinggal jalankan **1 perintah ini**:

```bash
ssh -i "$HOME/.ssh/awanda.pem" -p 8822 awanda@94.237.69.119 "bash /home/awanda/darkosync/rollback-spring.sh"
```

Script tersebut otomatis menghentikan `darkosync-backend-rust`, menyalakan kembali `darkosync-backend` (Spring Boot), dan menunggu `/api/health` hingga `UP`.

Atau secara manual di server:
```bash
ssh -i "$HOME/.ssh/awanda.pem" -p 8822 awanda@94.237.69.119 "
  cd /home/awanda/darkosync
  docker stop darkosync-backend-rust || true
  docker start darkosync-backend
  sleep 10
  docker ps --filter 'name=darkosync-backend' --format 'table {{.Names}}\t{{.Status}}'
  curl -fsS http://127.0.0.1:8081/api/health || true
  docker logs darkosync-backend --tail 30
"
```

Atau jika container `darkosync-backend` perlu dibuat ulang dari compose asli:
```bash
cd /home/awanda/darkosync
docker stop darkosync-backend-rust || true
export $(grep -v '^#' .env | xargs) && docker compose up -d backend
```

*(Setelah rollback, cek kembali `docker logs darkosync-backend --tail 50` dan pastikan aplikasi kembali normal.)*
