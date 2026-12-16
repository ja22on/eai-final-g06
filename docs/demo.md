# Panduan Demo 9 Skenario (Final Project EAI Kelompok 6)

Pastikan seluruh container aktif dengan `docker compose up -d --build` dan buka dua tab browser:
- **UI Toko (App A)**: `http://localhost:3000`
- **UI Gudang (App B)**: `http://localhost:3001`

---

## 1. Happy Path Dua UI + Telusuri `correlation_id`
1. Di **UI Toko (`:3000`)**, klik **Login Pembeli** → **Isi Akun Demo** (`mahasiswa` / `mahasiswa123`) → **Masuk**.
2. Pilih produk (mis. *Buku Tulis Campus A5*), atur jumlah `2`, klik **Pesan**.
3. Catat `transaction_id` (`TRX-...`) dan `correlation_id` (`corr-...`) pada notifikasi 202 Accepted.
4. Di **UI Gudang (`:3001`)**, klik **Login Operator** (`operator` / `operator123`), lihat transaksi muncul di antrean dengan status `allocated` (`v1`).
5. Klik **Proses Kemas** (`dikemas`, `v2`) → **Tandai Siap Diambil** (`siap_diambil`, `v3`) → **Selesaikan** (`selesai`, `v4`).
6. Kembali ke **UI Toko (`:3000`)**, buka tab **Daftar Pesanan** → **Detail & Timeline**, verifikasi seluruh status & `correlation_id` sinkron.

## 2. Data REST Tidak Ada / App B Tidak Tersedia
1. Jalankan `docker compose stop app-b`.
2. Di **UI Toko**, klik **Refresh Katalog**.
3. UI menampilkan pesan error jujur (`503 Layanan gudang tidak tersedia`) dengan tombol **Coba Lagi**, bukan sukses palsu.
4. Nyalakan kembali: `docker compose start app-b`.

## 3. gRPC Berhasil & Deadline Terlampaui
1. Happy path di atas membuktikan gRPC `CheckStockAvailability` berhasil (`app-a` log / timeline menampilkan hasil pre-check gRPC).
2. Untuk menguji **gRPC Deadline Exceeded**, kirim request dengan header simulasi delay `3000ms` (melebihi deadline `2.0s`):
   ```powershell
   $login = Invoke-RestMethod -Method Post http://localhost:8001/v1/auth/login -ContentType "application/json" -Body '{"username":"mahasiswa","password":"mahasiswa123"}'
   Invoke-WebRequest -Method Post http://localhost:8001/v1/orders -Headers @{Authorization="Bearer $($login.access_token)"; "X-Simulate-Grpc-Delay-Ms"="3000"} -ContentType "application/json" -Body '{"product_id":1,"quantity":1}'
   ```
   Respons mengembalikan **HTTP 504** (`gRPC CheckStockAvailability melewati deadline (2.0s)`) dan tidak membuat pesanan palsu.

## 4. Worker B Berhenti (Pause / Resume)
1. Di **UI Gudang (`:3001`)**, klik **Pause Worker**. Status berubah menjadi `PAUSED`.
2. Di **UI Toko (`:3000`)**, klik **Refresh Katalog** (REST B tetap jalan) lalu buat pesanan baru (gRPC pre-check tetap jalan, status di Toko `queued`).
3. Cek RabbitMQ (`http://localhost:15672`) → queue `campus.orders.allocate` memiliki pesan `Ready`.
4. Klik **Resume Worker** di **UI Gudang** → pesan langsung diproses menjadi `allocated` dan UI Toko ter-update.

## 5. Pesan Duplikat (Idempotency)
- Mengirim command dengan `message_id` yang sama dua kali ke `campus.orders.allocate` hanya mengurangi stok **1 kali** karena dilindungi tabel `inbox_messages` (`message_id` PRIMARY KEY).
- Terbukti pula pada automated test `test_worker_b_idempotency_and_outbox_atomicity`.

## 6. Retry Habis atau Kontrak Invalid → DLQ & Pemulihan Manual
1. Kirim payload kontrak invalid atau `simulate_transient_error: true` ke `campus.orders.allocate` melalui RabbitMQ Management (`http://localhost:15672`) atau CLI:
   ```json
   {"message_id":"msg-dlq-demo-1","schema_version":"1.0","command_type":"AllocateStock","correlation_id":"corr-dlq-1","transaction_id":"TRX-DLQ-1","occurred_at":"2026-12-03T01:30:00+07:00","product_id":1,"quantity":1,"simulate_transient_error":true}
   ```
2. Worker mencoba ulang hingga 3 kali (`command_retries`), lalu memindahkan pesan ke `campus.orders.allocate.dlq` dan `failed_messages` **sebelum** ACK pesan asal.
3. Di **UI Gudang (`:3001`)** → tab **Detail & DLQ**, klik **Requeue ke RabbitMQ** untuk memulihkan pesan.

## 7. Kafka Replay
```bash
docker compose exec app-a python /app/scripts/kafka_replay.py
```
Menunjukkan consumer group baru (`replay-demo-...`) membaca riwayat dari offset awal ke DB terpisah tanpa mengubah `app_a.db` atau mengirim ulang command bisnis.

## 8. Restart Aplikasi
```bash
docker compose stop app-a app-b
docker compose start app-a app-b
```
Data pesanan, outbox, inbox, dan inventori tetap bertahan di SQLite dan pemrosesan berlanjut normal.

## 9. Akses Tidak Berwenang
1. Panggil `POST http://localhost:8002/v1/operator/worker/pause` tanpa token → **401 Unauthorized**.
2. Panggil endpoint operator tersebut dengan token akun `mahasiswa` (role `pembeli`) → **403 Forbidden**.
