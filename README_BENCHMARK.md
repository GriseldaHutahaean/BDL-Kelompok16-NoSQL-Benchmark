# Kelompok 16 — Firestore vs CouchDB benchmark

Gunakan dokumen panduan lengkap yang menyertai paket ini. Ekstrak isi ZIP **langsung di root repo**, bukan ke subfolder baru. Jangan menimpa skrip preprocessing asli yang sudah digunakan jika ada perbedaan; pakai file hasil preprocessing Griselda yang hash-nya cocok. Jangan unggah dataset/credential.

## CMD Windows (root repo)
```cmd
python -m venv .venv
.venv\Scripts\activate
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
```
Salin .env.benchmark.example ke .env.benchmark (jangan timpa file yang sudah ada; ubah password lokal sebelum menjalankan CouchDB). Gabungkan aturan .gitignore.benchmark ke .gitignore. Simpan versi aktual (pip freeze, image ID/digest).

Dataset: Amazon Reviews 2023 All Beauty, 130.000. Gunakan `dataset/processed/reviews_130k.jsonl` dan `results/dataset_manifest.json` yang sama dengan milik Griselda. Jika perlu unduh raw dan jalankan `python scripts\prepare_dataset.py`, lalu `python scripts\validate_dataset.py`. Hash processed harus `dee9036f9480e23c38fc9d37c0e30317ee695be0d36449b2c8c317181e981cc3`. Runner menolak mismatch.

## Firestore emulator
Hanya untuk uji lokal; full benchmark setelah persetujuan dosen. Tidak perlu akun/kredensial Google.
```cmd
docker compose --env-file .env.benchmark -f compose.benchmark.yml --profile firestore up -d firestore
python scripts\run_benchmark.py --db firestore --mode emulator --stage check --pilot
python scripts\run_benchmark.py --db firestore --mode emulator --stage all --pilot --run-id k16-pilot-01 --confirm-reset
```
Pilot terpisah, bukan hasil final. Jika berhasil dan dosen mengizinkan, full pada mesin yang disepakati:
```cmd
python scripts\run_benchmark.py --db firestore --mode emulator --emulator-approved --stage insert --run-id k16-full-01 --confirm-reset
python scripts\run_benchmark.py --db firestore --mode emulator --emulator-approved --stage read --run-id k16-full-01
python scripts\run_benchmark.py --db firestore --mode emulator --emulator-approved --stage filter --run-id k16-full-01
python scripts\run_benchmark.py --db firestore --mode emulator --emulator-approved --stage update --run-id k16-full-01
```
Jangan stop emulator di antara empat tahap. Data emulator berada di memori. Screenshot per tahap.

## Cloud (opsi setelah dosen dan pemilik billing setuju)
Dedicated project Firestore Standard Native default DB, composite rating ASC + review_id ASC untuk collection full/pilot. Konfigurasikan ADC di luar repository; set BDL_FIRESTORE_PROJECT, hapus FIRESTORE_EMULATOR_HOST. Ganti mode emulator dengan `--mode cloud --allow-cloud-billing`, hapus `--emulator-approved`. Cloud **tidak otomatis gratis**; 390k writes dari tiga load saja, serta banyak read/delete tambahan. Jangan gunakan production project. Runner hanya reset target benchmark terisolasi, tidak seluruh database. Memori server / ukuran file backend N/A. Cloud vs local bukan lingkungan setara.

## CouchDB (Griselda)
Stop Firestore setelah semua tahap selesai. Stop container lama couchdb-bdl sementara jika ada (tidak menghapus data), jalankan container benchmark terisolasi:
```cmd
docker compose --env-file .env.benchmark -f compose.benchmark.yml --profile firestore stop firestore
docker compose --env-file .env.benchmark -f compose.benchmark.yml --profile couchdb up -d couchdb
python scripts\run_benchmark.py --db couchdb --mode local --stage check
python scripts\run_benchmark.py --db couchdb --mode local --stage all --pilot --run-id k16-pilot-01 --confirm-reset
```
Full: perintah tahap yang sama, ganti --db couchdb --mode local dan hapus persetujuan emulator. Gunakan satu mesin, alokasi setara dan pilot dulu. Port lokal 15984 (bukan server lama 5984).

## Hasil
```cmd
python scripts\analyze_results.py --firestore-run k16-full-01 --output k16-firestore-01
python scripts\generate_charts.py --analysis k16-firestore-01
```
Setelah kedua run lengkap dan berada di satu repo:
```cmd
python scripts\analyze_results.py --firestore-run k16-full-01 --couchdb-run k16-full-01 --output k16-comparison-01
python scripts\generate_charts.py --analysis k16-comparison-01
```
Hasil di results/<database>/<run-id>, results/comparison/<output>, figures/<output>. Jangan pakai hasil pilot untuk laporan final. Jika error, simpan bukti, perbaiki penyebab, gunakan run-id baru dan jalankan ulang seluruh empat tahap. Jangan hapus hasil aktual. Tiga ulangan valid wajib. Grafik mean ± simpangan baku sampel, NA tidak dianggap 0.

Paket menyediakan 8 skrip Python, konfigurasi, tes offline, dan README. Uji offline menggunakan fake adapter dan data sintetis, bukan hasil benchmark nyata; jalankan pilot pada komputer sendiri sebelum full benchmark. Perintah Docker/SDK perlu verifikasi langsung pada mesin aktual. Jangan telanjur menyimpulkan performa produksi dari emulator.
