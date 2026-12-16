# Arsitektur Sistem — Pesanan Toko Kampus (App A) & Gudang Toko (App B)

## Diagram Alur Integrasi

```mermaid
flowchart LR
    UA["UI Toko (localhost:3000)"] -->|"REST HTTP/JSON"| A["App A Backend (:8001)"]
    A -->|"REST GET /v1/products (timeout 4s)"| B["App B Backend (:8002)"]
    A -->|"gRPC Unary CheckStockAvailability (deadline 2s)"| BG["App B gRPC (:50051)"]
    A <-->|"SQLite Volume A"| DBA[("app_a.db: orders, outbox_commands, inbox_events, order_timeline")]
    A -->|"Dispatcher A (Publisher Confirm)"| RMQ["RabbitMQ: campus.orders.allocate & .dlq"]
    RMQ -->|"Worker B (Inbox + Retry + DLQ)"| B
    B <-->|"SQLite Volume B"| DBB[("app_b.db: products, fulfillments, inbox_messages, command_retries, failed_messages, outbox_events")]
    B -->|"Kafka Dispatcher B (acks=all, key=transaction_id)"| KFK["Kafka KRaft: fulfillment.status.changed"]
    KFK -->|"Kafka Consumer A (manual commit + version guard)"| A
    UB["UI Gudang (localhost:3001)"] -->|"REST + Auth Operator"| B
```

## Fungsi Masing-Masing Teknologi
1. **REST (HTTP/JSON)**: Mengambil katalog produk (`GET /v1/products`), melayani UI Toko & UI Gudang, login demo, serta tindakan operator terautentikasi.
2. **gRPC Unary (`CheckStockAvailability`)**: Pemeriksaan stok awal secara internal antara App A → App B (`app-b:50051`) memakai kontrak Protobuf (`contracts/stock.proto`) dan deadline (`2.0s`). Pre-check bukan reservasi stok final; App B tetap melakukan validasi dan pengurangan stok atomik di dalam transaksi RabbitMQ worker.
3. **RabbitMQ (`campus.orders.allocate`)**: Mengantrekan command `AllocateStock` secara asinkron dari Outbox App A ke Worker App B dengan publisher confirm, manual ACK setelah commit SQLite, retry persisten (`command_retries`), serta Dead-Letter Queue (`campus.orders.allocate.dlq` + `failed_messages`).
4. **Apache Kafka (`fulfillment.status.changed`)**: Menerbitkan event perubahan status pemenuhan (`allocated`, `rejected`, `dikemas`, `siap_diambil`, `selesai`) dengan partition key `transaction_id` dan `aggregate_version` yang selalu naik. Consumer App A mematikan auto-commit, melakukan deduplikasi `event_id` + **version guard**, menulis read model/timeline, lalu commit offset.

## Penanganan Version Guard & Versi Terlewat
- **Stale/Duplicate Version**: Jika `aggregate_version <= orders.last_event_version`, consumer mencatat `event_id` di `inbox_events` dan mengabaikan pembaruan agar status terbaru tidak tertimpa event lama.
- **Version Gap**: Jika `aggregate_version > last_event_version + 1`, consumer tetap menerapkan state terbaru yang valid ke read model `orders` sambil mencatat penanda `[gap_detected: vX->vY]` di `order_timeline` untuk audit dan dapat direkonstruksi lewat Kafka replay.

## Keterbatasan Sistem (Scope Lab)
- Menggunakan SQLite per aplikasi dengan mode WAL (cocok untuk demo satu node lokal, bukan multi-writer terdistribusi skala besar).
- Autentikasi memakai token HMAC sederhana dengan dua akun demo lokal (`mahasiswa` dan `operator`).
- Belum mendukung multi-item keranjang dalam satu transaksi (satu pesanan untuk satu SKU dengan jumlah 1–20).
