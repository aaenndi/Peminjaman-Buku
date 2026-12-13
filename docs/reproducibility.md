# Reproducibility & Uji Fresh Clone — Kelompok 2

Dokumen ini mencatat prosedur dan hasil uji *fresh clone* pada direktori serta nama project Compose terpisah (`docker compose -p ...`) tanpa file tambahan dari chat pribadi atau laptop pembuat.

---

## 1. Prosedur Uji Fresh Clone oleh Anggota Lain

Anggota yang **bukan** penyiap utama wajib menjalankan langkah berikut di folder baru atau perangkat lain:

1. **Clone & Checkout commit yang akan dikumpulkan:**
   ```powershell
   git clone https://github.com/aaenndi/Peminjaman-Buku>.git eai-g02-uji-bersih
   cd eai-g02-uji-bersih
   ```
2. **Buat `.env` dari `.env.example` tanpa file tambahan dari chat:**
   ```powershell
   Copy-Item .env.example .env
   ```
   *(Khusus host yang sudah memiliki RabbitMQ lokal di port `5672`/`15672`, ubah `RABBITMQ_AMQP_PORT=5673` dan `RABBITMQ_MGMT_PORT=15673` di `.env`.)*
3. **Jalankan pada nama project Compose baru agar tidak tercampur volume lama:**
   ```powershell
   docker compose -p eai-g02-fresh config --quiet
   docker compose -p eai-g02-fresh up -d --build
   docker compose -p eai-g02-fresh ps
   docker compose -p eai-g02-fresh logs --tail 100
   ```
4. **Verifikasi kesiapan & 2 UI:** Pastikan `rabbitmq`, `kafka`, `app-b`, dan `app-a` berstatus `(healthy)`, lalu buka `http://localhost:3000` (login `mahasiswa1` / `demo-user-a-123`) dan `http://localhost:3001` (login `petugas1` / `demo-operator-b-123`).
5. **Selesaikan 1 transaksi penuh (Happy Path) & telusuri `correlation_id`:** Ajukan reservasi `BK-001` di UI A (`202 Accepted`), ubah status menjadi `READY_FOR_PICKUP` di UI B, dan pastikan `correlation_id` sama pada kedua aplikasi serta UI A menampilkan status `READY_FOR_PICKUP` (`v2`).
6. **Jalankan test unit/contract & broker nyata:**
   ```powershell
   docker compose -p eai-g02-fresh exec -T app-b python -m pytest /tests/contracts /tests/unit_b -v -p no:cacheprovider
   docker compose -p eai-g02-fresh exec -T app-a python -m pytest /tests/contracts /tests/unit_a -v -p no:cacheprovider
   docker compose -p eai-g02-fresh exec -T app-a python -m pytest /tests/integration -v -p no:cacheprovider
   ```
7. **Uji Pause/Resume Worker B:** Pause Worker B di UI B, ajukan reservasi di UI A (pastikan tetap `PENDING` dan mengantre di RabbitMQ sementara katalog & gRPC B tetap berjalan), lalu Resume Worker B hingga selesai.
8. **Uji duplikat, restart aplikasi (`docker compose -p eai-g02-fresh restart app-a app-b`), dan Kafka replay** di tab 3 UI A (tanpa menggandakan command bisnis).
9. **Bersihkan hanya project uji sementara setelah selesai:**
   ```powershell
   docker compose -p eai-g02-fresh down -v
   ```
   *(Jangan jalankan `down -v` pada folder kerja utama tanpa backup.)*

---

## 2. Catatan Hasil Uji Bersih (Simulasi Fresh Copy Lokal)

| Parameter | Nilai Terukur |
|---|---|
| **OS Host** | Windows (Docker Desktop, Linux containers) |
| **Docker Engine** | `29.9.3` (MemTotal `8,173,408,256` bytes, `12` vCPU) |
| **Docker Compose** | `v5.7.1` |
| **Project Compose Uji** | `-p eai-g02-fresh` di folder sementara terpisah (`eai-g02-fresh-test`, hanya file repo tanpa `.env`/`__pycache__`/volume lama) |
| **Commit SHA** | *(Isi setelah `git init`/push & tag `final-v1.0` pada repo GitHub kelompok)* |
| **Tanggal Uji** | `2026-12-09` |

### Perintah & Hasil yang Diamati
1. `docker compose -p eai-g02-fresh config --quiet` &rarr; Exit `0`.
2. `docker compose -p eai-g02-fresh up -d --build` &rarr; Seluruh 6 container (`rabbitmq`, `kafka`, `app-b`, `app-a`, `web-b`, `web-a`) berjalan dan service backend/broker berstatus `(healthy)` dengan 4 volume baru (`eai-g02-fresh_*`) serta 15 data buku sintetis otomatis ter-seed.
3. `docker compose -p eai-g02-fresh exec -T app-b python -m pytest /tests/contracts /tests/unit_b -q -p no:cacheprovider` &rarr; **`10 passed in 1.52s`**.
4. `docker compose -p eai-g02-fresh exec -T app-a python -m pytest /tests/contracts /tests/unit_a -q -p no:cacheprovider` &rarr; **`9 passed in 1.06s`**.
5. `docker compose -p eai-g02-fresh exec -T app-a python -m pytest /tests/integration -q -p no:cacheprovider` &rarr; **`8 passed in 19.98s`** (menguji langsung happy path + `correlation_id`, pencarian kosong, gRPC `DEADLINE_EXCEEDED`, pause/resume worker B, duplikat RabbitMQ, retry habis ke failed queue + republish manual, Kafka replay ke consumer group/DB demo terpisah, dan akses tidak berwenang).
6. Cleanup project uji (`docker compose -p eai-g02-fresh down -v`) & menyalakan ulang stack utama dengan `docker compose start` &rarr; Semua service utama kembali `healthy` tanpa kehilangan volume utama.

### Kendala yang Ditemui & Solusi
- **Port `5672`/`15672` di host Windows sudah dipakai layanan lokal:** Diatasi dengan mengatur `RABBITMQ_AMQP_PORT=5673` dan `RABBITMQ_MGMT_PORT=15673` pada `.env` uji bersih (komunikasi antarcontainer tetap menggunakan `rabbitmq:5672`).
