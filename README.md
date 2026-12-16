# Final Project EAI — Kelompok 6 (Pesanan Toko Kampus & Gudang Toko)

Sistem terintegrasi dua aplikasi web terpisah menggunakan **FastAPI**, **SQLite** (database terpisah per aplikasi), **REST**, **gRPC unary**, **RabbitMQ**, dan **Apache Kafka (KRaft single-node)**:

- **App A (`app-a`) — Pesanan Toko Kampus**: Portal pembeli mahasiswa, katalog melalui REST, pre-check stok melalui gRPC unary, penyimpanan transaksi + outbox command, dispatcher RabbitMQ (publisher confirm), dan consumer Kafka untuk read model, timeline, serta version guard.
- **App B (`app-b`) — Gudang Toko**: Dashboard operasional gudang, REST API produk dan fulfillment, gRPC server (`WarehouseStockService`), worker RabbitMQ (inbox idempotency, retry persisten, DLQ, pause/resume), serta dispatcher event Kafka.

---

## 1. Prasyarat
- Docker Desktop / Docker Engine + Docker Compose v2
- Git
- (Opsional untuk menjalankan test lokal tanpa Docker) Python 3.12+ beserta dependency pada `requirements.txt`

---

## 2. Startup Lokal (Fresh Clone)

Salin contoh konfigurasi lokal terlebih dahulu:

**Windows PowerShell:**
```powershell
Copy-Item .env.example .env
```

**macOS / Linux:**
```bash
cp .env.example .env
```

Validasi dan jalankan seluruh service:
```bash
docker compose config --quiet
docker compose up -d --build
docker compose ps
docker compose logs --tail 100
```

### Kapan Sistem Siap Digunakan?
Jangan hanya mengandalkan status container `Up`. Pastikan seluruh check berikut sehat:
1. `docker compose ps` menunjukkan `rabbitmq`, `kafka`, `app-b`, dan `app-a` berstatus **`healthy`**.
2. Endpoint health memeriksa koneksi DB **dan** status background worker/gRPC:
   - App A: `http://localhost:8001/health` → `{"status": "ok", "workers": {"rabbit_dispatcher": "running", "kafka_consumer": "running"}}`
   - App B: `http://localhost:8002/health` → `{"status": "ok", "workers": {"rabbit_consumer": "running", "kafka_dispatcher": "running", "grpc_server": "running"}}`

---

## 3. URL & Port Layanan

| Komponen | URL / Alamat | Keterangan |
|---|---|---|
| **UI Toko Kampus (App A)** | http://localhost:3000 | Portal pembeli mahasiswa |
| **UI Gudang Toko (App B)** | http://localhost:3001 | Dashboard operator gudang |
| **REST & OpenAPI Docs A** | http://localhost:8001/docs | Swagger / OpenAPI App A |
| **REST & OpenAPI Docs B** | http://localhost:8002/docs | Swagger / OpenAPI App B |
| **RabbitMQ Management** | http://localhost:15672 | User/Pass demo: `guest` / `guest` |
| **gRPC Server B** | `app-b:50051` | Internal Docker Compose network |
| **Kafka Broker (KRaft)** | `kafka:9092` | Internal Docker Compose network |

---

## 4. Akun Demo Lokal
> Kredensial di bawah ini khusus untuk demo lokal dan pengujian.

| Peran | Username | Password | Hak Akses |
|---|---|---|---|
| **Pembeli (App A)** | `mahasiswa` | `mahasiswa123` | Membuat pesanan, melihat katalog dan timeline |
| **Operator Gudang (App B)** | `operator` | `operator123` | Update status (`dikemas`, `siap_diambil`, `selesai`), pause/resume worker, restock, dan recovery DLQ |

---

## 5. Menjalankan Pengujian

### Unit & Contract Tests (Tanpa Broker)

**Windows PowerShell:**
```powershell
python -m pip install -r requirements.txt
python -m pytest -q
```

**macOS / Linux:**
```bash
python3 -m pip install -r requirements.txt
python3 -m pytest -q
```

Test ini memverifikasi kontrak command/event/proto, idempotency `inbox_messages`, retry persisten, RBAC `401`/`403`, gRPC `DEADLINE_EXCEEDED`, REST error handling, dan Kafka consumer version guard.

### Integration Tests (Broker Nyata)

Pastikan `docker compose up -d --build` berhasil dan seluruh service berada dalam status sehat, lalu jalankan dari host:

**Windows PowerShell:**
```powershell
$env:RUN_BROKER_TESTS = "1"
python -m pytest tests/test_integration_brokers.py -v
```

**macOS / Linux:**
```bash
RUN_BROKER_TESTS=1 python3 -m pytest tests/test_integration_brokers.py -v
```

---

## 6. Panduan Pengoperasian

### Menghentikan & Menyalakan Kembali (Tanpa Menghapus Data)
```bash
docker compose stop
docker compose start
```
> **Penting:** Jangan gunakan `docker compose down -v` sebagai shutdown rutin karena akan menghapus volume RabbitMQ dan data di Compose.

Untuk menghentikan dan menghapus container tanpa menghapus volume:
```bash
docker compose down
```

Untuk menghapus seluruh data demo beserta volume RabbitMQ dan Kafka:
```bash
docker compose down -v
```

### Pause / Resume Worker B (Simulasi Antrean)
- Login sebagai `operator` di `http://localhost:3001`, lalu klik **Pause Worker**.
- REST API B dan gRPC `CheckStockAvailability` tetap aktif, sementara command `AllocateStock` menumpuk pada queue `campus.orders.allocate` di RabbitMQ (`http://localhost:15672`).
- Klik **Resume Worker** untuk memproses seluruh pesan antrean.

### Membaca & Memulihkan Dead-Letter Queue (DLQ)
- Pesan dengan kontrak invalid atau retry habis (`MAX_COMMAND_RETRIES=3`) dipindahkan ke queue `campus.orders.allocate.dlq` dan dicatat pada tabel `failed_messages`.
- Operator dapat memeriksa alasan gagal dan melakukan **Requeue** atau **Dismiss** melalui tab **Detail & DLQ** di UI Gudang (`http://localhost:3001`).

### Kafka Replay (Read Model Demo Terpisah)
```bash
docker compose exec app-a python /app/scripts/kafka_replay.py
```
Script ini memakai consumer group baru (`replay-demo-<timestamp>`) dari offset paling awal dan menulis hasil rekonstruksi ke database read-model terpisah (`/data/replay_read_model_<timestamp>.db`) tanpa mengubah `app_a.db` atau mengirim ulang command bisnis.

### Seed Ulang / Reset Data Demo & Backup SQLite
- **Backup SQLite:**
  ```powershell
  Copy-Item data/app-a/app_a.db data/app-a/app_a.db.bak
  Copy-Item data/app-b/app_b.db data/app-b/app_b.db.bak
  ```
- **Reset & Seed Produk Demo:**
  ```bash
  docker compose exec app-b python /app/scripts/seed_db.py
  ```
  Script ini memanggil `init_db()` dan akan mengisi produk bawaan apabila tabel produk masih kosong atau kurang dari sepuluh produk.
- **Rollback Versi Aplikasi:**
  ```bash
  git checkout <COMMIT_SHA_SEBELUMNYA>
  docker compose up -d --build
  ```

---

## 7. Troubleshooting
- **Halaman stuck di `"Memuat produk..."`**: Pastikan membuka `http://localhost:3000` dan `http://localhost:3001` dari Docker/FastAPI, **bukan** membuka `templates/index.html` melalui VS Code Live Server (yang dapat menyebabkan `/static/script.js` atau `/static/style.css` tidak dapat dimuat).
- **Katalog error (`503` / `504`)**: Periksa apakah container `app-b` sehat dengan `docker compose ps app-b` dan `docker compose logs app-b`.
- **Status pesanan tetap `pending` atau `queued`**: Periksa `docker compose logs app-a app-b`, status RabbitMQ, serta apakah worker App B sedang dipause.
- **Event/status tidak memperbarui App A**: Periksa `docker compose logs app-a` dan status kesehatan Kafka/consumer App A.
- **Container gagal start atau port bentrok**: Periksa `docker compose ps`, `docker compose logs`, dan pastikan port `3000`, `3001`, `8001`, `8002`, `5672`, `9092`, serta `15672` belum digunakan proses lain.
- **Perintah `docker compose up -d --build` gagal**: Jalankan `docker compose config --quiet` terlebih dahulu untuk memastikan konfigurasi Compose valid, lalu jalankan `docker compose logs` setelah container dicoba dibuat.
