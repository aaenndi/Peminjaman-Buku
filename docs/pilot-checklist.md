# Checklist Pilot & Kesiapan Lingkungan Lokal — Kelompok 2

## 1. Spesifikasi Lingkungan Terverifikasi
- **OS Host:** Windows (Docker Desktop, Linux containers / WSL2)
- **Docker Engine:** `29.9.3` (Memori dialokasikan ke Docker: ~7.61 GiB / 8,173,408,256 bytes; `12` vCPU)
- **Python Host:** `3.14.3` | **Python Container (Pinned):** `python:3.12-slim`
- **Image Broker (Pinned):**
  - RabbitMQ: `rabbitmq:3.13.7-management-alpine`
  - Kafka KRaft Single-Node (tanpa ZooKeeper): `apache/kafka:3.8.1`

## 2. Dependency Python Terkunci (`requirements.txt`)
- `fastapi==0.115.6`, `uvicorn[standard]==0.32.1`, `httpx==0.28.1`
- `aio-pika==9.5.4`, `aiokafka==0.12.0`
- `grpcio==1.68.1`, `grpcio-tools==1.68.1`, `protobuf==5.29.1`
- `pydantic==2.10.3`, `pydantic-settings==2.6.1`, `python-dotenv==1.0.1`
- `pytest==8.3.4`, `pytest-asyncio==0.24.0`

## 3. Hasil Pengukuran Resource & Health Pilot
Pengukuran dijalankan setelah semua container berstatus `healthy`:

| Container | Image | Limit Memori | Pemakaian Memori Aktual | CPU % | Status |
|---|---|---|---|---|---|
| `eai-final-g02-kafka-1` | `apache/kafka:3.8.1` | `640 MiB` (`-Xms256m -Xmx384m`) | `322.9 MiB` (`50.46%`) | `0.91%` | Healthy |
| `eai-final-g02-rabbitmq-1` | `rabbitmq:3.13.7-management-alpine` | `256 MiB` | `164.5 MiB` (`64.24%`) | `0.17%` | Healthy |
| `eai-final-g02-app-b-1` | `eai-final-g02-app-b` | `256 MiB` | `77.59 MiB` (`30.31%`) | `0.14%` | Healthy |
| `eai-final-g02-app-a-1` | `eai-final-g02-app-a` | `256 MiB` | `48.33 MiB` (`18.88%`) | `0.14%` | Healthy |

- **Total pemakaian memori pilot:** `~613.3 MiB` (limit gabungan `1,408 MiB`), aman dan tidak membebani OS.
- **Verifikasi Endpoint `/health`:**
  - `GET http://127.0.0.1:8001/health` -> `200 OK` (`{"service":"app-a","status":"healthy","checks":{"sqlite":true,"rabbitmq":true,"kafka":true},"errors":{}}`)
  - `GET http://127.0.0.1:8002/health` -> `200 OK` (`{"service":"app-b","status":"healthy","checks":{"sqlite":true,"rabbitmq":true,"kafka":true},"errors":{}}`)

## 4. Temuan & Catatan Kendala Pilot
1. **Bentrok port RabbitMQ host (`5672` & `15672`):** Di host Windows terdapat layanan lokal pada port `5672`/`15672`. Penanganan: `.env` lokal menggunakan `RABBITMQ_AMQP_PORT=5673` dan `RABBITMQ_MGMT_PORT=15673` (komunikasi antarcontainer internal tetap memakai `rabbitmq:5672`). `.env.example` tetap mencantumkan `5672`/`15672` dengan catatan alternatif `5673`/`15673`.
2. **Permission directory Kafka KRaft:** `apache/kafka:3.8.1` berjalan sebagai `uid=1000(appuser)`. Named volume `kafka_data` harus di-mount ke `/var/lib/kafka/data` (yang sudah berpemilik `appuser:root` di dalam image), bukan `/tmp/kraft-combined-logs`.
3. **Ketersediaan `git` di PATH:** Saat pengecekan awal, `git` tidak terdeteksi di PATH terminal. Pastikan Git for Windows sudah terpasang sebelum melakukan commit/branch/PR/tag.

## 5. Kesiapan `.gitignore` & `.env.example`
- `.env.example` hanya berisi kredensial demo lokal (`eai_demo_pass`, `demo-user-a-123`, `demo-operator-b-123`, `demo-service-token-g02-local-only`) tanpa secret produksi.
- `.gitignore` mengabaikan: `.env`, `*.db`, `*.sqlite*`, `*.db-wal`, `*.db-shm`, `data/`, `node_modules/`, `.venv/`, `__pycache__/`, `.pytest_cache/`, `volumes/`, `rabbitmq_data/`, `kafka_data/`, dan `*.log`.
