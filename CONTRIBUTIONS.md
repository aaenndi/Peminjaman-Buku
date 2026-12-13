# Kontribusi Anggota — Final Project EAI Kelompok 2

**Tema:** Aplikasi A (Reservasi Buku) & Aplikasi B (Layanan Peminjaman)  
**Panduan Pengisian:** Sebelum pengumpulan final (`final-v1.0`), lengkapi nama anggota, akun GitHub, serta tautan commit/PR nyata masing-masing anggota. Setiap anggota wajib berkontribusi dengan akun GitHub masing-masing (atau dicatat sebagai `Co-authored-by:` pada pekerjaan berpasangan) serta mampu menjelaskan minimal **1 API**, **1 pesan (command/event)**, dan **1 bukti pengujian**.

| No | Nama Anggota & Akun GitHub | Tanggung Jawab Utama | File / Fitur Spesifik | Tautan Commit / PR | Test & Bagian Demo yang Dijelaskan |
|---|---|---|---|---|---|
| 1 | Andi Syahtrisna Aqsho Arung (`@aaenndi`) | Aplikasi A (Backend & UI Portal Reservasi), Docker Compose, Integration Test, Fresh Clone & Dokumentasi | `app-a/app/*`, `web-a/*`, `compose.yaml`, `.env.example`, `tests/unit_a/*`, `tests/integration/*`, `docs/*`, `README.md` | Tag `final-v1.0` (commit awal & integrasi) | Unit test REST error/auth & 8 integration test broker nyata; menjelaskan REST `GET /v1/books`, gRPC `CheckCopyAvailability`, & Demo Happy Path UI A |
| 2 | Mutia Y.S (`@srimutia18-hue`) | Aplikasi B (Backend, Worker & UI Operator), Kontrak, Messaging Reliability & Kafka Replay | `app-b/app/*`, `web-b/*`, `contracts/*`, `app-a/app/event_processor.py`, `app-a/app/replay.py`, `tests/contracts/*`, `tests/unit_b/*` | Tag `final-v1.0` (co-authored) | Contract tests & unit test idempotency/retry/version guard (`tests/unit_b/test_app_b_unit.py`); menjelaskan Pause/Resume Worker B, Failed Queue, & Kafka Replay |
