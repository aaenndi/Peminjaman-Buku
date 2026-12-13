# Kontrak Messaging (RabbitMQ & Kafka) — Kelompok 2

## 1. Envelope Umum
Semua command RabbitMQ dan event Kafka menggunakan JSON UTF-8 dengan field wajib berikut:
- `message_id` (command) / `event_id` (event): UUID v4 unik per pesan.
- `schema_version`: `"1.0"`
- `correlation_id`: UUID v4 untuk menelusuri alur lintas Aplikasi A, RabbitMQ, Aplikasi B, dan Kafka.
- `transaction_id`: ID transaksi reservasi (`RES-...`) yang dihasilkan Aplikasi A.
- `occurred_at`: Timestamp ISO-8601 berzona waktu (contoh `2026-12-08T16:00:00+07:00`).

---

## 2. RabbitMQ Command (Aplikasi A -> Aplikasi B)
- **Topology:** Default exchange (`""`) / direct routing ke durable queue:
  - Main Queue: `loan.reserve_copy.command` (`durable=true`)
  - Retry Queue: `loan.reserve_copy.retry` (`durable=true`, `x-message-ttl=RABBITMQ_RETRY_DELAY_MS` default `3000` ms, `x-dead-letter-exchange=""`, `x-dead-letter-routing-key="loan.reserve_copy.command"`)
  - Failed Queue: `loan.reserve_copy.failed` (`durable=true`)
- **Publisher Confirm:** Dispatcher A menunggu konfirmasi broker sebelum mengubah status `outbox_commands` menjadi `SENT`.
- **Consumer ACK & Retry:**
  - Worker B melakukan `ACK` hanya setelah transaksi SQLite (`inbox_commands` + `loans` + `outbox_events`) berhasil commit.
  - Penghitung retry (`attempt_count`) disimpan di tabel `command_retries` SQLite B (dan header `x-retry-count`) agar restart container tidak mereset anggaran retry (`RABBITMQ_MAX_RETRIES=3`).
  - Jika pesan invalid atau retry habis (`attempt_count > 3`), pesan dipublikasikan ke `loan.reserve_copy.failed` (dengan publisher confirm) sebelum `ACK` pada pesan asal.
- **Payload `ReserveCopy`:**
```json
{
  "message_id": "8e1c8f92-2a1d-4d2c-9d25-6f28a3d80b12",
  "schema_version": "1.0",
  "correlation_id": "1d4a7c3a-5f20-414b-a1a7-98b0234dc9e1",
  "transaction_id": "RES-20261208-0001",
  "occurred_at": "2026-12-08T16:00:00+07:00",
  "command_type": "ReserveCopy",
  "book_id": "BK-001",
  "user_id": "mahasiswa1",
  "username": "mahasiswa1",
  "requested_copies": 1,
  "notes": "Diambil sore hari"
}
```

---

## 3. Kafka Event (Aplikasi B -> Aplikasi A)
- **Topic:** `reservation.status.changed` (3 partisi, `replication_factor=1` pada KRaft single-node).
- **Partition Key:** `transaction_id` (UTF-8) agar seluruh event milik satu transaksi selalu berurutan pada partisi yang sama.
- **Producer Confirm:** Dispatcher B menunggu `send_and_wait` sukses dari broker Kafka sebelum menandai `outbox_events` sebagai `SENT`.
- **Consumer Group Utama:** `app-a-reservation-readmodel` (`enable_auto_commit=false`, commit offset dilakukan setelah transaksi SQLite lokal `inbox_events` + `reservations` + `reservation_timeline` selesai commit).
- **Consumer Group Replay Demo:** `app-a-replay-demo-<id>` membaca dari offset awal ke DB read model terpisah (`/data/app_a_replay_demo.db`) tanpa mengulang command bisnis.
- **Version Guard:** Event dengan `aggregate_version <= current_version` ditolak (dicatat sebagai `IGNORED_STALE_VERSION` tanpa menimpa status). Jika `aggregate_version > current_version + 1` (versi terlewat), state diperbarui ke versi terbaru yang diterima sambil mencatat `VERSION_GAP_DETECTED` pada timeline/audit log agar operator dan pengembang dapat melacak event yang terlewat, dan versi lama yang datang terlambat tetap diabaikan.
- **Payload `reservation.status.changed`:**

## 4.  Daftar Kode status HTML
| Kode Status | Endpoint & Layanan | Pemicu di Dalam Kode | Penjelasan Logis untuk Dosen |
| :--- | :--- | :--- | :--- |
| **200 OK** | `GET /health`, `GET /v1/books`, `POST /v1/auth/login`, `POST /v1/replay` (`app-a` & `app-b`) | Permintaan sinkron berhasil diproses dan seluruh komponen *health check* (SQLite, RabbitMQ, Kafka, Worker) aktif. | Menandakan operasi baca (*read*), autentikasi, atau pemeriksaan kesehatan infrastruktur berjalan normal tanpa kendala. |
| **202 Accepted** | `POST /v1/reservations` (`app-a`) | Permintaan lulus *pre-check* gRPC, lalu `app-a` menyimpan status `PENDING` dan `outbox_commands` dalam 1 transaksi SQLite. | **Bukti arsitektur asinkron:** Server menerima permintaan tanpa memblokir pengguna untuk menunggu alokasi eksemplar di `app-b` selesai via RabbitMQ. |
| **400 Bad Request** | `POST /v1/operator/failed-messages/{message_id}/republish` (`app-b`) | Payload pesan di dalam *failed queue* bukan format JSON yang valid (`ValueError`) saat operator mencoba *republish*. | Mencegah pesan rusak (*poison message*) dikirim ulang secara otomatis ke antrean utama sebelum diperbaiki manual. |
| **401 Unauthorized** | `POST /v1/auth/login` (`app-a` & `app-b`) serta endpoint berproteksi token | Kredensial login tidak cocok (`hmac.compare_digest`) atau token JWT/service tidak valid. | Memisahkan hak akses antara portal mahasiswa (*member*), portal petugas (*operator*), dan komunikasi internal antar-service (`X-Service-Token`). |
| **404 Not Found** | `GET /v1/reservations/{id}` (`app-a`), `GET`/`POST /v1/operator/loans/{id}` (`app-b`) | ID transaksi reservasi, data peminjaman, atau `message_id` di *failed queue* tidak ditemukan di database/broker. | Validasi integritas referensi data sebelum operasi pembacaan detail atau perubahan status dilakukan. |
| **409 Conflict** | `POST /v1/reservations` (`app-a`) & `POST /v1/operator/loans/{id}/status` (`app-b`) | Stok buku habis saat *pre-check* gRPC (`is_available == False`) atau transisi status peminjaman melanggar aturan alur. | Menolak permintaan secara cepat (*fail-fast*) ketika *state* data saat ini bertentangan dengan aturan bisnis, tanpa merusak konsistensi transaksi. |
| **502 Bad Gateway** | `GET /v1/books` (`app-a`) | `app-a` bertindak sebagai *gateway* ke `app-b`, tetapi `app-b` mengembalikan status non-200 atau format JSON bukan array. | Menunjukkan batas tanggung jawab layanan (*fault isolation*): `app-a` tetap hidup dan melaporkan secara spesifik bahwa respons dari *upstream* (`app-b`) bermasalah. |
| **503 Service Unavailable** | `GET /health` (`app-a` & `app-b`), `GET /v1/books` (`app-a`), `GET /v1/operator/failed-messages` (`app-b`) | Salah satu dependensi kritis (SQLite, RabbitMQ, Kafka, Worker, atau koneksi ke `app-b`) mati atau tidak dapat dijangkau. | Memudahkan *monitoring* dan *container orchestrator* mendeteksi bahwa layanan sedang dalam kondisi *degraded* dan belum siap melayani trafik penuh. |
| **504 Gateway Timeout** | `GET /v1/books` (`app-a`) | Panggilan REST dari `app-a` ke `app-b` melewati batas waktu `REST_TIMEOUT_SECONDS` (default 3 detik). | Mencegah *cascading failure* (efek domino): jika `app-b` mengalami latensi tinggi, *thread*/*worker* di `app-a` tidak ikut menggantung selamanya. |


```json
{
  "event_id": "a6f82f4e-7b2b-4c5c-96f9-c91a3b7d4e21",
  "schema_version": "1.0",
  "correlation_id": "1d4a7c3a-5f20-414b-a1a7-98b0234dc9e1",
  "transaction_id": "RES-20261208-0001",
  "occurred_at": "2026-12-08T16:00:02+07:00",
  "aggregate_version": 1,
  "event_type": "reservation.status.changed",
  "status": "RESERVED",
  "book_id": "BK-001",
  "book_title": "Enterprise Integration Patterns",
  "user_id": "mahasiswa1",
  "allocated_copy_code": "BK-001-C1",
  "reason": "Eksemplar dialokasikan otomatis",
  "updated_by": "system-worker-b"
}
```
