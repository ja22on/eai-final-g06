# Catatan Reproduksibilitas Fresh Clone

Gunakan file ini untuk mencatat verifikasi fresh clone oleh anggota selain penyiap utama.

## Lingkungan Pengujian
- **OS**: (isi saat uji fresh clone, mis. Windows 11 / Ubuntu 24.04)
- **Versi Docker & Compose**: (`docker --version`, `docker compose version`)
- **Commit SHA**: (`git rev-parse HEAD`)
- **Nama Project Compose Uji Bersih**: `docker compose -p eai-fresh-test up -d --build`

## Checklist Verifikasi
- [ ] Clone repo pada folder baru & salin `.env.example` ke `.env`
- [ ] `docker compose config --quiet` sukses
- [ ] `docker compose up -d --build` berjalan dan semua service `healthy`
- [ ] Happy path Toko (`:3000`) ↔ Gudang (`:3001`) selesai & `correlation_id` cocok
- [ ] `python -m pytest -q` lulus seluruh unit & contract test
- [ ] Uji broker nyata (`RUN_BROKER_TESTS=1`) lulus
- [ ] Pause/Resume Worker B diuji dan antrean pulih
- [ ] Pesan duplikat tidak menggandakan efek bisnis
- [ ] `docker compose stop` lalu `docker compose start` mempertahankan database/outbox/inbox
- [ ] `scripts/kafka_replay.py` merekonstruksi read model demo pada DB terpisah
