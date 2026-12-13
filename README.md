# Final Project EAI — Kelompok 2
**Aplikasi A: Reservasi Buku** | **Aplikasi B: Layanan Peminjaman**

Proyek ini mengimplementasikan dua aplikasi web terpisah (UI, backend, dan database SQLite masing-masing) yang terintegrasi melalui **REST**, **gRPC Unary**, **RabbitMQ**, dan **Apache Kafka (KRaft single-node)**.

ANGGOTA KELOMPOK:
2413000003 ANDI SYAHTRISNA AQSHO ARUNG
2413000000 MUTIA Y.S
---

## 1. Prasyarat
- **Docker Engine / Docker Desktop** + **Docker Compose v2** (Windows menggunakan Linux containers / WSL2).
- **Git** untuk kolaborasi branch, pull request, dan tag final.
- **Koneksi internet saat build awal** untuk mengunduh base image (`python:3.12-slim`, `nginx:1.27-alpine`, `rabbitmq:3.13.7-management-alpine`, `apache/kafka:3.8.1`) dan dependency Python.

---

## 2. Kontrak Startup Lokal (Fresh Clone)

1. **Clone repository dan masuk ke direktori proyek:**
   ```powershell
   git clone https://github.com/aaenndi/Peminjaman-Buku>.git
   cd <Peminjaman-Buku>
   ```
2. **Salin konfigurasi contoh menjadi `.env` lokal:**
   - **Windows PowerShell:**
     ```powershell
     Copy-Item .env.example .env
     ```
   - **macOS / Linux:**
     ```bash
     cp .env.example .env
     ```
   > **Catatan bentrok port Windows:** Jika port `5672`/`15672` sudah dipakai layanan RabbitMQ lokal di host, ubah `RABBITMQ_AMQP_PORT=5673` dan `RABBITMQ_MGMT_PORT=15673` di `.env` (komunikasi internal antarcontainer tetap menggunakan `rabbitmq:5672`).
3. **Validasi konfigurasi, build, dan jalankan seluruh service:**
   ```powershell
   docker compose config --quiet
   docker compose up -d --build
   docker compose ps
   docker compose logs --tail 100
   ```

### Kapan Sistem Dinyatakan Benar-Benar Siap?
Jangan hanya mengandalkan status container `Up`. Pastikan seluruh kondisi berikut terpenuhi:
1. `docker compose ps` menampilkan `rabbitmq`, `kafka`, `app-b`, dan `app-a` berstatus **`(healthy)`**, serta `web-a` dan `web-b` berstatus `Up`.
2. Endpoint health backend mengembalikan HTTP `200`:
   - `http://127.0.0.1:8001/health` &rarr; `checks.sqlite=true`, `checks.rabbitmq=true`, `checks.kafka=true`, `checks.background=true`.
   - `http://127.0.0.1:8002/health` &rarr; `checks.sqlite=true`, `checks.rabbitmq=true`, `checks.kafka=true`, `checks.worker=true`.
3. Startup broker yang lebih lambat ditangani otomatis melalui `depends_on: condition: service_healthy` serta loop reconnect/retry di worker dan dispatcher kedua aplikasi.

---

## 3. Daftar URL Lokal, Port, & Akun Demo

| Komponen | Akses dari Host / Internal | Keterangan |
|---|---|---|
| **UI A (Portal Reservasi Buku)** | `http://localhost:3000` | Maksimal 3 tampilan: Katalog/Form, Daftar Permintaan, Detail/Timeline & Replay |
| **UI B (Konsol Layanan Peminjaman)** | `http://localhost:3001` | Maksimal 3 tampilan: Antrean/Ringkasan & Kontrol Worker, Detail Tindakan, Queue Gagal |
| **REST API A (Swagger/OpenAPI)** | `http://localhost:8001/docs` | Health: `http://localhost:8001/health` |
| **REST API B (Swagger/OpenAPI)** | `http://localhost:8002/docs` | Health: `http://localhost:8002/health` |
| **RabbitMQ Management UI** | `http://localhost:15672` (atau `15673` di `.env` jika 15672 terpakai) | Inspeksi queue `loan.reserve_copy.*` |
| **gRPC Server B** | Internal Compose `app-b:50051` | Operasi unary `CheckCopyAvailability` |
| **Kafka KRaft Broker** | Internal Compose `kafka:9092` (Host `127.0.0.1:19092`) | Topic `reservation.status.changed` |

### Akun Demo Lokal (Tidak untuk Layanan Nyata)
Kredensial berikut didefinisikan di [`.env.example`](.env.example) / `.env` dan **tidak** ditanam di bundle frontend:
- **Pengguna Aplikasi A (`member`):** Username `andi` | Password `andi123`
- **Operator Aplikasi B (`operator`):** Username `mutia` | Password `mutia123`
- **RabbitMQ Management Lokal:** Username `eai_user` | Password `eai_demo_pass`

---

## 4. Menjalankan Pengujian Otomatis

Pengujian dibagi terpisah antara **unit/contract test** (tanpa broker) dan **integration test** (memakai RabbitMQ, Kafka, gRPC, dan REST nyata):

- **Jalankan semua suite secara berurutan:**
  - Windows PowerShell: `./scripts/run_tests.ps1`
  - Linux / macOS: `./scripts/run_tests.sh`
- **Menjalankan masing-masing suite:**
  ```powershell
  # 1. Unit & Contract Tests (App B + Contracts)
  docker compose exec -T app-b python -m pytest /tests/contracts /tests/unit_b -v -p no:cacheprovider

  # 2. Unit & Contract Tests (App A + Contracts)
  docker compose exec -T app-a python -m pytest /tests/contracts /tests/unit_a -v -p no:cacheprovider

  # 3. Integration Test Broker Nyata (terpisah dari unit test)
  docker compose exec -T app-a python -m pytest /tests/integration -v -p no:cacheprovider
  ```

---

## 5. Shutdown Rutin, Pemulihan & Reset Data Demo

- **Menghentikan service secara rutin (volume DB & broker TETAP AMAN):**
  ```powershell
  docker compose stop
  ```
- **Menyalakan kembali service:**
  ```powershell
  docker compose start
  ```
- **PERINGATAN:** **JANGAN** menggunakan `docker compose down -v` sebagai shutdown rutin karena perintah tersebut menghapus volume `app_a_data`, `app_b_data`, `rabbitmq_data`, dan `kafka_data`.
- **Reset data demo ke 15 buku awal secara eksplisit:**
  ```powershell
  docker compose exec -T app-b python -m app.seed_cli --reset
  docker compose exec -T app-a python -m app.seed_cli --reset
  ```

---

## 6. Troubleshooting Singkat
- **Error port `5672` atau `15672` already in use:** Ubah `RABBITMQ_AMQP_PORT=5673` dan `RABBITMQ_MGMT_PORT=15673` pada `.env`, lalu jalankan ulang `docker compose up -d`.
- **Kafka gagal start dengan error permission `/tmp/kraft-combined-logs`:** Pastikan `compose.yaml` tetap me-mount `kafka_data:/var/lib/kafka/data` dengan `KAFKA_LOG_DIRS=/var/lib/kafka/data`.
- **UI A gagal memuat katalog (`503`/`504`):** Periksa apakah `app-b` berjalan sehat di `http://127.0.0.1:8002/health`. Ini perilaku error handling yang disengaja agar UI tidak menampilkan sukses palsu.
- **Command tidak terproses di B (status tetap `PENDING` di A):** Cek apakah Worker B sedang dalam mode `paused` di UI B (`http://localhost:3001`) atau `/health` B; klik **Resume Worker B** untuk memproses antrean.

---

## 7. Daftar Kontrak & Dokumentasi Lengkap
- **Kontrak:** [`contracts/books.proto`](contracts/books.proto), [`contracts/openapi-app-a.json`](contracts/openapi-app-a.json), [`contracts/openapi-app-b.json`](contracts/openapi-app-b.json), [`contracts/asyncapi.yaml`](contracts/asyncapi.yaml), [`contracts/messaging.md`](contracts/messaging.md)
- **Arsitektur & Diagram:** [`docs/architecture.md`](docs/architecture.md)
- **Checklist Pilot & Resource:** [`docs/pilot-checklist.md`](docs/pilot-checklist.md)
- **Hasil Pengujian & Panduan Demo 12 Menit:** [`docs/testing-and-demo.md`](docs/testing-and-demo.md)
- **Panduan Operasional (Worker, DLQ, Replay, Backup/Restore, Rollback):** [`docs/operations.md`](docs/operations.md)
- **Uji Fresh Clone & Reproducibility:** [`docs/reproducibility.md`](docs/reproducibility.md)
- **Kontribusi Anggota:** [`CONTRIBUTIONS.md`](CONTRIBUTIONS.md)
- **Panduan Tag Final, SHA & Pengumpulan LMS:** [`docs/github-and-lms-submission.md`](docs/github-and-lms-submission.md)
