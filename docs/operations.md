# Panduan Operasional Sistem — Kelompok 2

Dokumen ini menjelaskan prosedur operasional standar untuk menjalankan, menghentikan, memantau, memulihkan antrean gagal, melakukan replay Kafka, backup/restore SQLite, serta rollback versi aplikasi.

---

## 1. Startup & Verifikasi Kesiapan Sistem

1. Pastikan file `.env` sudah dibuat dari `.env.example`:
   ```powershell
   Copy-Item .env.example .env
   ```
   > **Catatan Windows:** Jika port `5672`/`15672` sudah dipakai layanan RabbitMQ lokal, ubah `RABBITMQ_AMQP_PORT=5673` dan `RABBITMQ_MGMT_PORT=15673` di `.env`.
2. Validasi dan nyalakan semua container:
   ```powershell
   docker compose config --quiet
   docker compose up -d --build
   docker compose ps
   docker compose logs --tail 100
   ```
3. **Verifikasi Kesiapan Nyata (jangan hanya melihat status `Up`):**
   - Periksa `/health` kedua backend:
     - `http://127.0.0.1:8001/health` harus `200 OK` dengan `checks.sqlite=true`, `checks.rabbitmq=true`, `checks.kafka=true`, `checks.background=true`.
     - `http://127.0.0.1:8002/health` harus `200 OK` dengan `checks.sqlite=true`, `checks.rabbitmq=true`, `checks.kafka=true`, `checks.worker=true` (`worker_state` bernilai `"running"` atau `"paused"`).
   - Jika salah satu task background crash, `/health` akan mengembalikan `503` (worker tidak pernah diam-diam mati sementara API melaporkan sehat).

---

## 2. Shutdown Rutin & Menghentikan/Pause Worker B

### A. Shutdown Rutin Docker Compose
- **Hentikan seluruh service tanpa menghapus volume:**
  ```powershell
  docker compose stop
  ```
- **Nyalakan kembali seluruh service:**
  ```powershell
  docker compose start
  ```
- **Rebuild setelah mengubah kode/Dockerfile:**
  ```powershell
  docker compose up -d --build
  ```
- **PERINGATAN KERAS:** **JANGAN** gunakan `docker compose down -v` sebagai shutdown rutin karena akan menghapus volume `app_a_data`, `app_b_data`, `rabbitmq_data`, dan `kafka_data`.

### B. Pause & Resume Worker B (Tanpa Mematikan API B)
- **Melalui UI B (`http://localhost:3001`):** Login sebagai `petugas1`, lalu klik **Pause Worker B** atau **Resume Worker B** pada tab *Antrean & Ringkasan*.
- **Melalui REST API (dengan token operator):**
  - Pause: `POST http://127.0.0.1:8002/v1/operator/worker/pause`
  - Resume: `POST http://127.0.0.1:8002/v1/operator/worker/resume`
- Selama `paused`, API REST `GET /v1/books` dan gRPC `CheckCopyAvailability` tetap melayani permintaan, sedangkan command `ReserveCopy` akan mengantre aman di `loan.reserve_copy.command`.

---

## 3. Membaca Queue Gagal & Pemulihan Manual

1. **Inspeksi melalui UI B:** Buka `http://localhost:3001` &rarr; tab **3. Queue Gagal & Pemulihan**. Terlihat daftar pesan di `loan.reserve_copy.failed` beserta `failure_reason`, `attempt_count`, dan `correlation_id`.
2. **Inspeksi melalui RabbitMQ Management UI:** Buka `http://localhost:15672` (atau `http://localhost:15673` sesuai `.env`), login (`eai_user` / `eai_demo_pass`), pilih tab **Queues and Streams** &rarr; `loan.reserve_copy.failed` &rarr; **Get messages** (gunakan mode *Nack message requeue true* agar pesan tidak hilang).
3. **Pemulihan Manual (Republish Aman):**
   - Klik **Republish ke Command Queue** pada UI B (atau panggil `POST http://127.0.0.1:8002/v1/operator/failed-messages/{message_id}/republish`).
   - Backend B akan membaca pesan dari `loan.reserve_copy.failed`, membersihkan flag uji / memperbarui catatan jika diminta, mereset `command_retries`, mengirim pesan ke `loan.reserve_copy.command` dengan **publisher confirm**, mencatat bukti transfer pada tabel `failed_transfers` (`REPUBLISHED_TO_COMMAND_BEFORE_ACK`), dan **barulah melakukan `ACK`** pada pesan asal di failed queue.

---

## 4. Kafka Replay (Read Model Demo Terpisah)

- **Melalui UI A:** Buka `http://localhost:3000` (login `mahasiswa1`) &rarr; tab **3. Detail, Timeline & Replay** &rarr; klik **Jalankan Replay Kafka**.
- **Melalui CLI di dalam container:**
  ```powershell
  docker compose exec -T app-a python -m app.replay
  ```
- **Cara Kerja & Batasan:**
  - Menggunakan consumer group baru (`app-a-replay-demo-<id>`) dan database SQLite terpisah (`/data/app_a_replay_demo.db`).
  - Tidak mereset offset group utama (`app-a-reservation-readmodel`) dan tidak mengirim ulang command ke RabbitMQ.
  - Hanya membaca event yang masih berada dalam retention period broker Kafka.

---

## 5. Backup, Restore SQLite & Reset Data Demo

### A. Backup SQLite Konsisten (Online Backup API)
Gunakan API `.backup` milik SQLite di dalam container agar aman saat WAL aktif, lalu salin ke folder host `backups/` (yang diabaikan `.gitignore`):
```powershell
New-Item -ItemType Directory -Force backups | Out-Null
docker compose exec -T app-a python -c "import sqlite3; src=sqlite3.connect('/data/app_a.db'); dst=sqlite3.connect('/data/app_a.backup.db'); src.backup(dst); dst.close(); src.close()"
docker compose exec -T app-b python -c "import sqlite3; src=sqlite3.connect('/data/app_b.db'); dst=sqlite3.connect('/data/app_b.backup.db'); src.backup(dst); dst.close(); src.close()"
docker compose cp app-a:/data/app_a.backup.db ./backups/app_a.backup.db
docker compose cp app-b:/data/app_b.backup.db ./backups/app_b.backup.db
```

### B. Restore SQLite dari Backup
Hentikan kedua backend agar tidak ada penulisan DB saat menimpa file, salin file backup, lalu nyalakan lagi:
```powershell
docker compose stop app-a app-b
docker compose cp ./backups/app_a.backup.db app-a:/data/app_a.db
docker compose cp ./backups/app_b.backup.db app-b:/data/app_b.db
docker compose start app-a app-b
```

### C. Reset Data Demo Eksplisit (Tanpa `docker compose down -v`)
Untuk mengembalikan 15 buku sintetis awal dan membersihkan transaksi uji tanpa menghapus volume atau menyalin database produksi:
```powershell
docker compose exec -T app-b python -m app.seed_cli --reset
docker compose exec -T app-a python -m app.seed_cli --reset
```

---

## 6. Rollback Versi Aplikasi

Jika versi baru bermasalah setelah merge/deploy lokal:
1. Cek riwayat commit atau tag stabil:
   ```powershell
   git log --oneline -n 10
   git tag -l
   ```
2. Backup SQLite terlebih dahulu (Bagian 5A di atas).
3. Checkout ke commit SHA atau tag stabil sebelumnya (atau `git revert <SHA>` pada branch baru):
   ```powershell
   git checkout <COMMIT_SHA_STABIL>
   docker compose up -d --build
   ```
4. Verifikasi `/health` pada `8001` dan `8002` kembali `200 OK`, serta jalankan `scripts/run_tests.ps1`.
