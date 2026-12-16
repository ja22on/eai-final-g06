# RabbitMQ Command Contracts (App A -> App B)

## Queues
- **Primary Command Queue**: `campus.orders.allocate` (`durable=true`)
- **Failed / Dead-Letter Queue**: `campus.orders.allocate.dlq` (`durable=true`)

## Command: `AllocateStock`
Dikirim oleh **Dispatcher App A** dari tabel `outbox_commands` menggunakan RabbitMQ **publisher confirm**.
Diproses oleh **Worker App B** secara idempoten dengan `inbox_messages` (`message_id` UNIQUE).

### Schema JSON
```json
{
  "message_id": "550e8400-e29b-41d4-a716-446655440000",
  "schema_version": "1.0",
  "command_type": "AllocateStock",
  "correlation_id": "corr-8a1f9c2d3e4b",
  "transaction_id": "TRX-20261203-0001",
  "occurred_at": "2026-12-03T01:30:00+07:00",
  "product_id": 1,
  "quantity": 2,
  "requested_by": "mahasiswa"
}
```

### Field Specification
| Field | Type | Required | Description |
|---|---|---|---|
| `message_id` | string (UUID) | Yes | Unique message identifier for RabbitMQ deduplication (`inbox_messages`). |
| `schema_version` | string | Yes | Contract version, currently `"1.0"`. |
| `command_type` | string | Yes | Must be `"AllocateStock"`. |
| `correlation_id` | string | Yes | End-to-end tracing ID across App A, gRPC, RabbitMQ, App B, and Kafka. |
| `transaction_id` | string | Yes | Business transaction ID (`TRX-...`) owned by App A and tracked by App B. |
| `occurred_at` | string (ISO-8601 + TZ) | Yes | Timestamp with timezone offset (`+07:00` or `Z`). |
| `product_id` | integer (> 0) | Yes | Target product ID in Warehouse B. |
| `quantity` | integer (1..20) | Yes | Requested stock quantity to allocate. |
| `requested_by` | string | Yes | Demo user identifier from App A. |

## Retry & Dead-Letter Policy
1. **Contract/Validation Failure** (JSON rusak, field wajib hilang, `quantity <= 0`, `schema_version` tidak didukung):
   - Tidak di-retry; langsung dipindahkan ke `campus.orders.allocate.dlq` dan dicatat di tabel `failed_messages` dengan alasan kegagalan, lalu message asal di-ACK setelah tersimpan.
2. **Transient Processing Error** (mis. DB error sementara atau simulasi error):
   - Counter `attempts` disimpan persisten pada tabel `command_retries` berdasarkan `message_id` agar restart worker tidak mengulang anggaran retry dari nol.
   - Maksimum `MAX_COMMAND_RETRIES` (default `3`) dengan jeda eksponensial/berjeda (`RETRY_DELAY_SECONDS`, default `1.5s`).
   - Jika retry habis, pesan dipublish ke `campus.orders.allocate.dlq` (dengan publisher confirm) dan disimpan di `failed_messages` **sebelum** message asal di-ACK.
3. **Manual Recovery**:
   - Operator B terautentikasi dapat melihat daftar `failed_messages` di UI Gudang dan melakukan **Recover / Requeue** (mengirim ulang ke `campus.orders.allocate` atau menandai selesai) maupun **Dismiss**.
