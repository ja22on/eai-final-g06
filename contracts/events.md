# Kafka Event Contracts (App B -> App A)

## Topic & Partitioning
- **Topic**: `fulfillment.status.changed`
- **Kafka Partition Key**: `transaction_id` (memastikan seluruh event untuk satu transaksi berada pada partition yang sama secara terurut).
- **Consumer Group Utama (App A)**: `store-fulfillment-consumer` (`enable_auto_commit=False`, offset di-commit **setelah** transaksi SQLite lokal berhasil commit).

## Event: `fulfillment.status.changed`
Diterbitkan oleh **Kafka Dispatcher App B** dari tabel `outbox_events` (dengan `acks="all"`).

### Schema JSON
```json
{
  "event_id": "evt-9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
  "schema_version": "1.0",
  "event_type": "fulfillment.status.changed",
  "correlation_id": "corr-8a1f9c2d3e4b",
  "transaction_id": "TRX-20261203-0001",
  "aggregate_version": 1,
  "occurred_at": "2026-12-03T01:30:02+07:00",
  "product_id": 1,
  "product_name": "Buku Tulis Campus A5",
  "quantity": 2,
  "status": "allocated",
  "reason": "Stok berhasil dialokasikan oleh gudang",
  "updated_by": "warehouse-worker"
}
```

### Status Lifecycle & `aggregate_version`
1. `pending` (App A lokal saat transaksi dibuat, HTTP `202`)
2. `queued` (App A lokal setelah `AllocateStock` terkonfirmasi masuk RabbitMQ)
3. `allocated` (`aggregate_version = 1` dari Worker B) atau `rejected` (`aggregate_version = 1` bila stok tidak cukup / produk tidak ditemukan)
4. `dikemas` (`aggregate_version = 2` oleh Operator B terautentikasi)
5. `siap_diambil` (`aggregate_version = 3` oleh Operator B terautentikasi)
6. `selesai` (`aggregate_version = 4` oleh Operator B terautentikasi)
7. `rejected` (`aggregate_version >= 2` bila ditolak manual oleh Operator B sebelum selesai; stok yang sudah dialokasikan dikembalikan secara atomik)

### Idempotency & Version Guard (App A Consumer)
1. **Deduplikasi (`inbox_events`)**: setiap `event_id` yang sudah diproses disimpan di `inbox_events`; event duplikat diabaikan tanpa mengubah state bisnis.
2. **Version Guard**: jika `aggregate_version <= orders.last_event_version`, status terbaru **tidak** ditimpa oleh event versi lama/usang (namun dicatat sebagai duplikat/stale di log).
3. **Out-of-order / Version Gap**: jika `aggregate_version > orders.last_event_version + 1` (ada versi terlewat), state terbaru tetap diterapkan ke read model `orders` dengan catatan `gap_detected` pada `order_timeline` agar UI jujur menampilkan kondisi dan operator/replay dapat menelusuri riwayat dari Kafka.

## Kafka Replay
Replay dijalankan menggunakan **consumer group baru** (mis. `replay-demo-<timestamp>`) dari `auto_offset_reset="earliest"` ke database read-model demo terpisah (`data/replay/replay_read_model.db`), tanpa mereset consumer group utama dan tanpa memicu ulang command bisnis ke RabbitMQ.
