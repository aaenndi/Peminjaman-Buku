# Arsitektur & Alur Integrasi — Kelompok 2

## 1. Gambaran Umum Komponen
Proyek **Kelompok 2** terdiri atas dua aplikasi web yang terpisah UI, backend, proses, dan database SQLite-nya:
- **Aplikasi A (Reservasi Buku):** `web-a` (`:3000`) + `app-a` (`:8001`, SQLite `/data/app_a.db` & `/data/app_a_replay_demo.db` pada volume `app_a_data`).
- **Aplikasi B (Layanan Peminjaman):** `web-b` (`:3001`) + `app-b` (`:8002` REST & `:50051` gRPC, SQLite `/data/app_b.db` pada volume `app_b_data`).
- **Broker Command:** RabbitMQ (`rabbitmq:3.13.7-management-alpine`, volume `rabbitmq_data`).
- **Broker Event:** Apache Kafka KRaft single-node tanpa ZooKeeper (`apache/kafka:3.8.1`, volume `kafka_data`).

```mermaid
flowchart LR
    U["Browser Pengguna A (:3000)"] -->|HTTP/JSON| WA["web-a"]
    WA -->|REST| A["app-a (:8001)"]
    A <-->|SQLite| DBA[("app_a.db + replay_demo.db")]

    O["Browser Operator B (:3001)"] -->|HTTP/JSON| WB["web-b"]
    WB -->|REST| B["app-b (:8002 / :50051)"]
    B <-->|SQLite| DBB[("app_b.db")]

    A -->|"1. GET /v1/books (REST + Timeout)"| B
    A -->|"2. CheckCopyAvailability (gRPC Unary + Deadline)"| B
    A -->|"4. ReserveCopy (Publisher Confirm)"| RMQ["RabbitMQ"]
    RMQ -->|"5. Consume + ACK pasca-commit"| B
    B -->|"6. reservation.status.changed (Key=transaction_id)"| K["Kafka KRaft"]
    K -->|"7. Consume + Commit offset pasca-commit"| A
```

---

## 2. Sequence Alur Standar (1–8)

```mermaid
sequenceDiagram
    autonumber
    participant UI_A as UI A (:3000)
    participant App_A as Backend A (:8001)
    participant RMQ as RabbitMQ
    participant App_B as Backend/Worker B (:8002/:50051)
    participant Kafka as Kafka KRaft
    participant UI_B as UI B (:3001)

    UI_A->>App_A: GET /v1/books
    App_A->>App_B: GET /v1/books (X-Service-Token, timeout 3s)
    App_B-->>App_A: 200 OK (15 buku sintetis)
    App_A-->>UI_A: Tampilkan katalog

    UI_A->>App_A: POST /v1/reservations
    App_A->>App_B: gRPC CheckCopyAvailability (deadline 2s)
    App_B-->>App_A: Pre-check ketersediaan sesaat
    Note over App_A: 1 TX SQLite: simpan PENDING + outbox_commands
    App_A-->>UI_A: 202 Accepted (transaction_id, correlation_id)

    App_A->>RMQ: Publish ReserveCopy (publisher confirm)
    RMQ-->>App_A: Confirm OK -> tandai outbox SENT

    RMQ->>App_B: Deliver ReserveCopy
    Note over App_B: Cek inbox_commands + validasi stok + alokasi copy + outbox_events (1 TX)
    App_B-->>RMQ: ACK setelah commit

    App_B->>Kafka: Publish reservation.status.changed (key=transaction_id)
    Kafka-->>App_B: Broker ACK -> tandai outbox SENT

    Kafka->>App_A: Consume event (auto-commit OFF)
    Note over App_A: Cek inbox_events + Version Guard -> update read model & timeline
    App_A-->>Kafka: Commit offset setelah SQLite commit
    UI_A->>App_A: Polling tiap 3 detik -> tampil RESERVED (v1)

    UI_B->>App_B: Operator ubah status READY_FOR_PICKUP
    Note over App_B: aggregate_version + 1, event_id baru -> outbox_events
    App_B->>Kafka: Publish event v2
    Kafka->>App_A: Update read model -> READY_FOR_PICKUP (v2)
```

---

## 3. Penjelasan Desain Konsistensi & Version Guard
1. **Transactional Outbox + Inbox:** A menyimpan `reservations` + `outbox_commands` dalam 1 transaksi; B menyimpan `loans` + `inbox_commands` + `outbox_events` dalam 1 transaksi sebelum `ACK`.
2. **Persisted Retry Counter:** Tabel `command_retries` di `app_b.db` menyimpan `attempt_count` per `message_id` sehingga restart container tidak mereset anggaran retry (`RABBITMQ_MAX_RETRIES=3`).
3. **Version Guard & Versi Terlewat (`app-a/app/event_processor.py`):**
   - Jika `event.aggregate_version <= current_version`: dicatat sebagai `IGNORED_STALE_VERSION` dan **tidak menimpa** state yang lebih baru.
   - Jika `event.aggregate_version > current_version + 1` (ada versi terlewat, mis. `v1` langsung ke `v3`): event `v3` tetap memproyeksikan status terbaru karena membawa state agregat terkini, sambil mencatat `VERSION_GAP_DETECTED` pada timeline untuk audit; jika `v2` datang terlambat setelahnya, version guard akan otomatis mengabaikannya.
