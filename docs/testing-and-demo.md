# Laporan Pengujian Otomatis & Panduan Demo Langsung — Kelompok 2

## 1. Suite Pengujian Otomatis (Terpisah antara Unit/Contract dan Broker Nyata)

### A. Unit & Contract Test (Tanpa Broker, Offline)
- **App B + Contracts:**
  ```powershell
  docker compose exec -T app-b python -m pytest /tests/contracts /tests/unit_b -v -p no:cacheprovider
  ```
  - **Hasil Terukur:** `10 passed in 1.23s`
  - Cakupan: validasi kontrak `ReserveCopyCommand` & `ReservationStatusEvent`, konsistensi `books.proto` & `asyncapi.yaml`, kesesuaian route OpenAPI, idempotency `inbox_commands`, validasi stok transaksional (`BK-015` ditolak), penghitung retry persisten (`command_retries`), `FAILED_PERMANENT` pada payload invalid, transisi status & pengembalian stok saat `REJECTED`, serta kontrol akses `401`/`403`.
- **App A + Contracts:**
  ```powershell
  docker compose exec -T app-a python -m pytest /tests/contracts /tests/unit_a -v -p no:cacheprovider
  ```
  - **Hasil Terukur:** `9 passed in 1.06s`
  - Cakupan: 4 test kontrak + `version guard` menolak versi lama (`STALE_IGNORED`), deteksi versi terlewat (`VERSION_GAP_DETECTED`) sambil tetap menolak event lama yang datang terlambat, deduplikasi `inbox_events`, penanganan `ConnectError` (`503`) / `ReadTimeout` (`504`) pada REST katalog, dan proteksi peran `member` (`401`/`403`).

### B. Integration Test Broker Nyata (RabbitMQ + Kafka KRaft + gRPC + REST + SQLite)
- **Perintah:**
  ```powershell
  docker compose exec -T app-a python -m pytest /tests/integration -v -p no:cacheprovider
  ```
- **Hasil Terukur:** `8 passed in 20.09s` (`tests/integration/test_broker_integration.py`)
- **Daftar Test Lulus:**
  1. `test_integration_happy_path_and_correlation_trace`
  2. `test_integration_rest_empty_search`
  3. `test_integration_grpc_deadline_exceeded`
  4. `test_integration_pause_and_resume_worker_b`
  5. `test_integration_duplicate_rabbitmq_command_idempotent`
  6. `test_integration_retry_exhausted_failed_queue_and_manual_republish`
  7. `test_integration_kafka_replay_separate_group_and_db`
  8. `test_integration_unauthorized_access`

---

## 2. Matriks Bukti 9 Skenario Wajib

| # | Skenario | Cara Menguji / Reproduksi | Bukti yang Teramati |
|---|---|---|---|
| 1 | **Happy path dua UI** | Login UI A (`http://localhost:3000`, `mahasiswa1`) & UI B (`http://localhost:3001`, `petugas1`). Pilih `BK-001` &rarr; Pre-Check gRPC &rarr; Ajukan Reservasi (`202`). Di UI B, buka transaksi &rarr; klik **Tandai Siap Diambil**. | Status di UI A berubah `PENDING` &rarr; `RESERVED` (`v1`) &rarr; `READY_FOR_PICKUP` (`v2`) dalam ~3 detik; `correlation_id` sama pada kedua UI & timeline. |
| 2 | **Data REST tidak ada / B tidak tersedia** | Cari judul acak di UI A (`count=0`), lalu uji `docker compose stop app-b` dan klik **Muat Katalog** di UI A (kembalikan dengan `docker compose start app-b`). | Pencarian kosong menampilkan pesan tidak ditemukan. Saat `app-b` berhenti, backend A mengembalikan HTTP `504` (`REST timeout (3.00s) saat mengambil katalog dari Aplikasi B`) dan UI A menampilkan banner error jujur; setelah `start app-b`, kembali `200 OK` (`15` buku). |
| 3 | **RPC berhasil & deadline terlampaui** | Di UI A klik **Pre-Check gRPC** normal (`BK-001`), lalu buka *Opsi Uji Demo*: isi `Deadline gRPC = 100` ms & `Simulasi Delay Server = 1000` ms, klik **Pre-Check gRPC**. | Normal: `gRPC OK: Tersedia ...`. Deadline terlampaui: HTTP `504` dengan pesan `gRPC DEADLINE_EXCEEDED (0.10s)` langsung dari server `grpc.aio` B. |
| 4 | **Worker B berhenti/pause lalu pulih** | Di UI B klik **Pause Worker B**. Di UI A muat katalog (berhasil), cek gRPC (berhasil), ajukan reservasi baru. Lalu klik **Resume Worker B** di UI B. | Selama pause, `command_ready` naik di antrean RabbitMQ & status di UI A tetap `PENDING`. Setelah resume, command diproses menjadi `RESERVED` (`v1`). |
| 5 | **Pesan duplikat** | Jalankan `test_integration_duplicate_rabbitmq_command_idempotent` (mengirim 2x pesan dengan `message_id` identik langsung ke `loan.reserve_copy.command`). | Hanya 1 record `loans` dibuat dan `available_copies` berkurang 1x; pesan kedua terdeteksi `inbox_commands` dan di-ACK tanpa efek ganda. |
| 6 | **Retry habis / kontrak invalid ke failed queue** | Di UI A buka *Opsi Uji Demo*, klik **Isi Catatan Uji Retry Habis (`[FORCE_TRANSIENT_ERROR]`)**, ajukan reservasi. Tunggu ~10 detik, buka tab 3 UI B (**Queue Gagal & Pemulihan**), lalu klik **Republish ke Command Queue**. | Setelah 3x retry berjeda (`command_retries` tersimpan), pesan masuk ke `loan.reserve_copy.failed` (`RETRY_EXHAUSTED`). Saat republish manual, audit log `REPUBLISHED_TO_COMMAND_BEFORE_ACK` tercatat sebelum ACK asal dan transaksi pulih ke `RESERVED`. |
| 7 | **Kafka replay** | Di UI A tab 3 (**Detail, Timeline & Replay**), klik **Jalankan Replay Kafka**. | Consumer group baru (`app-a-replay-demo-*`) membaca topic `reservation.status.changed` ke DB terpisah (`/data/app_a_replay_demo.db`). Jumlah `loans` di B tidak bertambah. |
| 8 | **Restart aplikasi** | Pause worker B, buat reservasi (`PENDING`), jalankan `docker compose restart app-a app-b`, cek status masih `PENDING`, lalu klik **Resume Worker B**. | Data SQLite, outbox, inbox, dan state pause bertahan (`PENDING` tetap ada pasca-restart); setelah resume selesai menjadi `RESERVED` (`BK-009-C1`). |
| 9 | **Akses tidak berwenang** | Panggil `POST /v1/operator/worker/pause` tanpa token atau memakai token `member` Aplikasi A (`mahasiswa1`). | Tanpa token ditolak `401 Unauthorized`; token `member` ditolak `403 Forbidden`. |

---

## 3. Pilihan 3 Skenario Kegagalan untuk Demo Langsung (12 Menit + 5 Menit Tanya Jawab)

Agar demo langsung berjalan padat, visual, dan meyakinkan dalam 12 menit, disarankan menampilkan **Happy Path + Kafka Replay** disertai **3 Skenario Kegagalan Terbaik** berikut:

1. **Skenario Kegagalan 1 — Worker B Di-Pause (`Worker B berhenti & pulih`)**
   - *Kenapa dipilih:* Memperlihatkan langsung di kedua UI dan RabbitMQ Management (`http://localhost:15673`) bahwa API REST/gRPC B tetap hidup sementara command mengantre di broker dan pulih otomatis saat di-resume.
2. **Skenario Kegagalan 2 — Retry Habis ke Failed Queue & Pemulihan Manual**
   - *Kenapa dipilih:* Memperlihatkan tiga mekanisme reliability sekaligus secara visual: retry berjeda dengan batas 3x (`[FORCE_TRANSIENT_ERROR]`), perpindahan ke `loan.reserve_copy.failed`, dan pemulihan manual operator (`Republish` dengan publisher confirm sebelum ACK).
3. **Skenario Kegagalan 3 — gRPC `DEADLINE_EXCEEDED`**
   - *Kenapa dipilih:* Cepat (~1 detik), membuktikan gRPC unary `CheckCopyAvailability` benar-benar melewati jaringan dengan kontrak `.proto` dan timeout/deadline nyata, bukan fungsi lokal.

> **Skenario Cadangan & Bukti Log/Video Singkat:**
> Skenario *Pesan Duplikat*, *REST B Tidak Tersedia (`docker compose stop app-b`)*, *Restart Aplikasi*, dan *Akses Tidak Berwenang* didukung oleh output `pytest` suite integrasi (`8 passed`) serta log CLI/rekaman video singkat 3–5 menit sebagai cadangan.

### Alokasi Waktu Demo 12 Menit
- **Menit 00:00 – 02:00:** Arsitektur singkat (2 app, 2 SQLite terpisah, REST, gRPC, RabbitMQ, Kafka KRaft) & status container `healthy`.
- **Menit 02:00 – 05:00:** **Happy Path 2 UI** (`mahasiswa1` reservasi `BK-001` &rarr; `correlation_id` ditelusuri ke UI B &rarr; `petugas1` ubah ke `READY_FOR_PICKUP` &rarr; UI A polling tampilkan `v2`).
- **Menit 05:00 – 06:30:** **Kegagalan 1 (gRPC `DEADLINE_EXCEEDED`)** di UI A.
- **Menit 06:30 – 08:30:** **Kegagalan 2 (Pause/Resume Worker B)** di UI B + UI A + RabbitMQ Management UI.
- **Menit 08:30 – 10:30:** **Kegagalan 3 (Retry Habis & Republish Failed Queue)** di UI A &rarr; UI B.
- **Menit 10:30 – 12:00:** **Kafka Replay** di tab 3 UI A + ringkasan bukti test otomatis (`15` unit/contract + `8` integration broker nyata).
- **+ 5 Menit:** Tanya jawab & penjelasan kode per anggota.
