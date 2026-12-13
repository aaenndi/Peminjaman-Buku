# Panduan Kolaborasi GitHub, Tag Final & Pengumpulan LMS — Kelompok 2

## 1. Alur Kolaborasi GitHub
1. Buat 1 repository GitHub untuk Kelompok 2 (boleh `public` atau `private`).
   - **Jika `private`:** Undang akun GitHub dosen pengampu sebagai collaborator dan pastikan undangan sudah berstatus **accepted** sebelum tenggat pengumpulan.
2. Setiap anggota melakukan clone menggunakan akun GitHub masing-masing:
   ```powershell
   git clone https://github.com/aaenndi/Peminjaman-Buku>.git
   cd <Peminjaman-Buku>
   ```
3. Kerjakan fitur pada branch terpisah, buat Pull Request (PR), minta rekan kelompok melakukan review, lalu merge ke `main` setelah test lulus:
   ```powershell
   git checkout -b feat/nama-fitur
   # ... edit dan test ...
   git status   # pastikan .env, *.db, __pycache__ TIDAK masuk staging!
   git add .
   git commit -m "feat: deskripsi perubahan"
   git push -u origin feat/nama-fitur
   ```
   - Jika bekerja berpasangan (*pair programming*), sertakan trailer pada commit message:
     `Co-authored-by: Nama Rekan <email-github-rekan@users.noreply.github.com>`
4. Lengkapi [`CONTRIBUTIONS.md`](../CONTRIBUTIONS.md) dengan tautan commit/PR nyata tiap anggota sebelum membuat tag final.

---

## 2. Verifikasi Sebelum Tagging Final
Pastikan poin-poin berikut bersih sebelum membuat tag `final-v1.0`:
- `git status` bersih dan file `.env`, `*.db`, `*.sqlite*`, `.venv/`, `node_modules/`, volume broker **tidak** ikut ter-commit (`git ls-files` hanya berisi kode, kontrak, test, Compose, `.env.example`, dan dokumentasi).
- Uji *fresh clone* telah dijalankan oleh anggota lain dan dicatat di [`docs/reproducibility.md`](reproducibility.md).
- Seluruh unit/contract test dan integration test broker nyata lulus.

---

## 3. Membuat Tag Final (`final-v1.0`) & Mengambil SHA Commit Lengkap
Jalankan perintah berikut pada commit `main` yang sudah disepakati seluruh kelompok:

```powershell
git checkout main
git pull origin main
git tag -a final-v1.0 -m "Final project EAI submission"
git push origin main
git push origin final-v1.0
```

Ambil **SHA commit lengkap (40 karakter)** target tag:
- **Linux / macOS / Git Bash:**
  ```bash
  git rev-parse final-v1.0^{commit}
  ```
- **Windows PowerShell** (wajib beri tanda kutip agar `{}` tidak diartikan khusus oleh PowerShell):
  ```powershell
  git rev-parse "final-v1.0^{commit}"
  ```
- Alternatif jika ragu: buka halaman **Tags / Releases** di GitHub, klik tag `final-v1.0`, lalu salin SHA commit lengkap 40 karakter.

---
## 4. Templat Pengumpulan di LMS
Salin dan lengkapi format berikut saat mengumpulkan di LMS:

```markdown
- **Kelompok:** Kelompok 2
- **Anggota:**
  1. Andi Syahtrisna Aqsho Arung (2413000003) - https://github.com/aaenndi
  2. Mutia Y.S (2413000018) - https://github.com/srimutia18-hue

- **Tema:** Aplikasi A: Reservasi Buku | Aplikasi B: Layanan Peminjaman
- **URL Repo GitHub:** https://github.com/aaenndi/Peminjaman-Buku
- **Tag Final:** final-v1.0
- **Commit SHA Lengkap (40 karakter):** <TEMPEL_HASIL_git_rev-parse_final-v1.0^{commit}>
- **URL/Path Video Demo (3–5 menit):** <URL Google Drive / YouTube Unlisted / path yang dapat diakses dosen>
- **Lokasi Dokumen Penting dalam Repo:**
  - README: `README.md`
  - Kontrak API & Messaging: `contracts/books.proto`, `contracts/openapi-app-a.json`, `contracts/openapi-app-b.json`, `contracts/asyncapi.yaml`, `contracts/messaging.md`
  - Hasil Test & Panduan Demo: `docs/testing-and-demo.md`
  - Panduan Operasional & Reproducibility: `docs/operations.md`, `docs/reproducibility.md`
  - Kontribusi Anggota: `CONTRIBUTIONS.md`
- **Daftar Fitur Selesai:**
  - REST katalog `GET /v1/books` (A -> B) dengan timeout, validasi status HTTP, dan penanganan B tidak tersedia.
  - gRPC unary `CheckCopyAvailability` (A -> B) dengan deadline dan error handling nyata (pre-check sesaat; B tetap validasi stok dalam transaksi).
  - Transactional Outbox di A (`POST /v1/reservations` -> HTTP `202` + `transaction_id` & `correlation_id`) + publisher confirm RabbitMQ `ReserveCopy`.
  - Worker B dengan deduplikasi `inbox_commands` (`message_id`), alokasi eksemplar & `outbox_events` atomik sebelum ACK, retry berjeda dengan penghitung tersimpan di `command_retries`, failed queue (`loan.reserve_copy.failed`), serta pemulihan manual (republish dengan publisher confirm sebelum ACK asal).
  - Kontrol `Pause / Resume` Worker B khusus peran operator sementara REST & gRPC B tetap aktif; `/health` jujur memantau kesehatan worker & broker.
  - Kafka event `reservation.status.changed` (partition key `transaction_id`), manual offset commit pasca-transaksi DB lokal, version guard + deteksi versi terlewat, UI A auto-polling 3 detik, dan Kafka replay ke consumer group & SQLite demo terpisah.
  - 15 unit/contract test + 8 real-broker integration test terpisah, serta verifikasi fresh clone.
- **Keterbatasan:**
  - Menggunakan single-node Kafka KRaft dan SQLite lokal untuk lingkungan lab (tidak ditujukan untuk multi-node production cluster).
  - Autentikasi memakai akun demo lokal yang dikonfigurasi melalui `.env` (bukan OAuth/SSO produksi).
  - Riwayat replay Kafka bergantung pada masa retensi topic di broker lokal.
- **Bantuan Eksternal / AI:** <Sesuaikan pernyataan jujur sesuai aturan kelas, misalnya penggunaan asisten AI untuk perancangan struktur kode, skrip pengujian, dan penyusunan dokumentasi dengan verifikasi dan pengujian langsung oleh kelompok.>
```

---

## 5. Daftar Isi Video Demo Cadangan (3–5 Menit)
1. **0:00 – 0:45:** Tunjukkan `docker compose ps`, status `healthy`, dan kedua UI (`:3000` & `:3001`).
2. **0:45 – 2:00:** Happy path lengkap: login kedua UI, Pre-Check gRPC, Ajukan Reservasi (`202`), lihat status `RESERVED` di B & A, operator B ubah ke `READY_FOR_PICKUP` (`v2`), tunjukkan `correlation_id` sama pada timeline A.
3. **2:00 – 3:15:** Tunjukkan 3 skenario kegagalan: (a) gRPC `DEADLINE_EXCEEDED`, (b) Pause/Resume Worker B + antrean RabbitMQ, (c) Retry habis (`[FORCE_TRANSIENT_ERROR]`) ke Failed Queue & Republish manual.
4. **3:15 – 4:15:** Jalankan **Kafka Replay** di tab 3 UI A dan tampilkan hasil test otomatis (`scripts/run_tests.ps1`).
