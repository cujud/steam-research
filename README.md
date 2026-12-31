# Steam Reviews — Proyek Big Data

Proyek ini mengolah dataset ulasan Steam (±21,7 juta baris) dengan PySpark, mulai dari ingestion dan pemeriksaan kualitas data, pipeline medallion (Bronze–Silver–Gold) berbasis Delta Lake, analisis eksploratif, hingga benchmark performa CSV vs Parquet, Pandas vs PySpark, dan optimasi Spark.

Seluruh pemrosesan utama memakai Spark DataFrame API. Pandas hanya dipakai untuk hasil agregasi kecil saat membuat grafik atau tabel benchmark.

## Struktur Proyek

| Path | Keterangan |
| --- | --- |
| `notebooks/pipeline/steam.ipynb` | Pekan 10: ingestion CSV, schema check, missing values, duplikat, EDA awal, dan pemeriksaan timestamp. |
| `notebooks/pipeline/transform.ipynb` | Pekan 11: pembersihan data dan pembentukan star schema Parquet (`fact_reviews`, `dim_game`, `dim_author`). |
| `notebooks/pipeline/bronze.ipynb` | Tahap 1: menyimpan CSV mentah ke Parquet apa adanya beserta validasi jumlah baris. |
| `notebooks/pipeline/silver.ipynb` | Tahap 2: pembersihan, deduplikasi, dan penyimpanan tiga tabel Delta (star schema). |
| `notebooks/pipeline/gold.ipynb` | Tahap 3: tabel agregat siap pakai `game_monthly`, `language_stats`, dan `playtime_stats`. |
| `notebooks/pipeline/kualitas.ipynb` | Tahap 4: karantina baris bermasalah dan laporan kualitas data per alasan. |
| `notebooks/pipeline/delta_merge.ipynb` | Tahap 5: demo `MERGE` per tahun, idempotensi, riwayat versi Delta, dan schema enforcement. |
| `notebooks/analisis/analisis.ipynb` | Analisis review per tahun, per game, lama bermain, per bahasa, dan pengaruh PUBG. |
| `notebooks/benchmark/benchmark.ipynb` | Benchmark CSV vs Parquet pada data penuh. |
| `notebooks/benchmark/benchmark_pandas.ipynb` | Benchmark Pandas vs PySpark untuk ukuran 1, 2, 4, dan 8 GB. |
| `notebooks/benchmark/benchmark_lanjutan.ipynb` | Benchmark shuffle partition, broadcast vs sort-merge join, filter partisi, dan Parquet vs Delta. |
| `src/steam_pipeline.py` | Definisi schema, opsi baca CSV, aturan kualitas, `clean_reviews`, pembentuk fakta/dimensi, dan `create_spark`. Dipakai bersama oleh notebook, generator sampel, dan tes. |
| `src/make_sample.py` | Membuat sampel CSV kecil dari dataset penuh untuk uji cepat. |
| `src/spark_server.py` | Menjalankan Spark Connect di jaringan lokal agar bisa diakses anggota kelompok lain. |
| `tests/` | Unit test untuk schema, aturan pembersihan, star schema, dan pembuat sampel. |
| `hasil/` | Grafik analisis (`analisis_*.png`), hasil benchmark (`*.csv`), dan tangkapan layar Spark UI (`spark_ui.png`). |
| `requirements.txt`, `pytest.ini` | Dependensi Python dan konfigurasi pytest. |
| `steam_reviews.csv` | Dataset mentah lokal, sekitar 7,6 GiB (8.171.787.229 byte), tidak disimpan di Git. |
| `steam_reviews.csv.zip` | Arsip dataset, tidak disimpan di Git. |
| `parquet/`, `lakehouse/`, `sample/`, `.spark-tmp/` | Output dan berkas sementara, tidak disimpan di Git. |

## Prasyarat

- Python yang kompatibel dengan PySpark 4.3.0 (eksekusi terakhir memakai Python 3.14; Python 3.11+ disarankan).
- Java/JDK 17.
- VS Code dengan ekstensi Jupyter, atau Jupyter Notebook/JupyterLab.
- RAM yang memadai. Notebook pipeline memakai `spark.driver.memory = 8g`; dengan 4 GB, `transform.ipynb` gagal (`Java heap space`) pada data penuh. Nilai ini bisa diubah lewat environment variable `STEAM_DRIVER_MEMORY`.
- Ruang disk kosong sekitar 30 GB untuk data penuh. Notebook pipeline memeriksa sisa disk dan berhenti jika kurang dari 30 GB.
- Tidak perlu CUDA/GPU; Spark berjalan lokal dengan CPU (`local[*]`).

Dependensi utama di `requirements.txt`: `pyspark==4.3.0`, `jupyter==1.1.1`, `pandas==2.3.3`, `pyarrow==27.0.0`, `matplotlib==3.11.2`, `pytest==9.2.0`, dan `delta-spark==4.5.0`.

## Menjalankan Proyek

### 1. Siapkan environment

Di Windows (PowerShell):

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Di Linux/macOS:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Letakkan `steam_reviews.csv` di folder utama proyek.

### 2. Jalankan notebook

Jalankan Jupyter dari folder utama proyek, lalu buka notebook sesuai urutan. Semua notebook otomatis berpindah ke folder utama proyek dengan mencari `src/steam_pipeline.py`, sehingga aman dibuka dari subfolder `notebooks/`.

```bash
jupyter lab
```

Urutan yang disarankan:

1. `notebooks/pipeline/steam.ipynb` — ingestion dan EDA awal.
2. `notebooks/pipeline/transform.ipynb` — membuat `parquet/fact_reviews`, `dim_game`, `dim_author`.
3. `notebooks/pipeline/bronze.ipynb` — membuat `lakehouse/bronze` (Parquet).
4. `notebooks/pipeline/silver.ipynb` — membuat `lakehouse/silver/{fact_reviews,dim_game,dim_author}` (Delta).
5. `notebooks/pipeline/gold.ipynb` — membuat `lakehouse/gold/{game_monthly,language_stats,playtime_stats}`.
6. `notebooks/pipeline/kualitas.ipynb` — membuat `lakehouse/karantina` dan `lakehouse/laporan_kualitas`.
7. `notebooks/pipeline/delta_merge.ipynb` — demo `MERGE` pada tabel terpisah `lakehouse/demo_merge`.
8. Notebook analisis dan benchmark.

Setiap notebook bisa dijalankan dengan mode sampel dengan mengubah `SAMPLE = True` di cell awal (memakai `sample/steam_reviews_sample.csv` dan `sample/lakehouse/`). Notebook transformasi, analisis, dan benchmark memakai environment variable berikut jika lokasi data berbeda:

| Environment variable | Dipakai oleh | Bawaan |
| --- | --- | --- |
| `STEAM_CSV` | `transform`, `benchmark`, `make_sample` | `steam_reviews.csv` |
| `STEAM_PARQUET` | `transform`, `analisis`, `benchmark`, `benchmark_lanjutan` | `parquet` |
| `STEAM_LAKEHOUSE` | `benchmark_lanjutan` | `lakehouse` |
| `STEAM_DRIVER_MEMORY` | `steam_pipeline.create_spark` | `8g` |

### 3. Membuat sampel kecil

```bash
python src/make_sample.py
```

Perintah ini membuat `sample/steam_reviews_sample.csv` (default 0,1% baris, sekitar 22 ribu baris). Sampel diambil berdasarkan hash `review_id` sehingga hasilnya deterministik dan kedua salinan duplikat ikut terambil. Baris dengan jumlah tidak valid atau `timestamp_updated` yang salah selalu disertakan. Opsi: `--fraction`, `--source`, `--target`.

### 4. Menjalankan tes

```bash
pytest
```

Tes memakai Spark lokal dengan heap 1 GB dan data CSV kecil buatan sendiri, jadi tidak membutuhkan dataset penuh. Cakupannya meliputi pembacaan CSV multiline/kutip, validasi header, normalisasi kolom, deduplikasi, teks whitespace Unicode, nilai jumlah tidak valid, konversi timestamp dan zona waktu UTC, penanda playtime janggal, pemilihan review terbaru untuk `dim_author`, keutuhan join star schema, dan generator sampel.

### 5. Spark Connect untuk kelompok (opsional)

```bash
python src/spark_server.py
python src/spark_server.py --memory 8g --port 15002 --new-token
```

Server mencetak URL `sc://<IP-LAN>:<port>/;authorization=Bearer%20<token>` yang bisa dipakai teman sekelompok memakai `pyspark-client` tanpa perlu Java. Path dibaca relatif terhadap folder proyek di laptop server. Koneksi tidak dienkripsi dan pemegang token bisa menjalankan kode di laptop server, jadi hanya bagikan di jaringan tepercaya. Hentikan dengan Ctrl+C.

## Alur Pemrosesan dan Aturan Data

### Schema dan pembacaan CSV

CSV memiliki 23 kolom termasuk kolom indeks pertama tanpa nama. Kolom indeks dibuang setelah dibaca sehingga tersisa **22 kolom**. Kolom `votes_helpful`, `votes_funny`, `author.num_games_owned`, dan `author.num_reviews` dibaca sebagai `LongType` karena beberapa nilainya melebihi batas integer 32-bit; jika dibaca sebagai `IntegerType`, nilai tersebut diam-diam menjadi `null`.

Pembacaan memakai mode `PERMISSIVE` dengan `multiLine=true`, `quote='"'`, `escape='"'`, `encoding=UTF-8`, dan `header=true`. `multiLine` diperlukan karena teks review bisa berisi baris baru. Konsekuensinya, seluruh CSV dibaca oleh satu task.

### Aturan pembersihan (`steam_pipeline.clean_reviews`)

1. **Normalisasi nama kolom:** titik diganti garis bawah (`author.steamid` → `author_steamid`).
2. **Deduplikasi** berdasarkan `review_id`.
3. **Teks kosong:** `app_name`, `language`, dan `review` yang hanya berisi whitespace (termasuk Unicode) diubah menjadi `null`; barisnya tetap dipertahankan.
4. **Nilai jumlah tidak valid:** nilai pada empat kolom jumlah yang negatif atau melebihi batas integer 32-bit (`2.147.483.647`) diubah menjadi `null`, lalu kolomnya di-cast ke `int`.
5. **Timestamp:** epoch detik diubah menjadi tipe `timestamp` (UTC); ditambah kolom `year`. `timestamp_updated` yang lebih awal dari `timestamp_created` diubah menjadi `null`; `author_last_played` yang bernilai 0 atau negatif diubah menjadi `null`.
6. **Playtime janggal:** jika `author_playtime_at_review > author_playtime_forever`, nilai aslinya tidak diubah, tetapi baris ditandai `playtime_inconsistent = true` agar bisa disaring saat analisis.

Pembersihan menghasilkan star schema:

| Tabel | Isi | Kunci |
| --- | --- | --- |
| `fact_reviews` | Satu baris per review, dipartisi per `year` | `review_id` |
| `dim_game` | Satu baris per game | `app_id` |
| `dim_author` | Satu baris per pemain, memakai nilai `num_games_owned`/`num_reviews` dari review terbaru (jika sama, `review_id` terbesar) | `author_steamid` |

`fact_reviews` disimpan dengan `repartitionByRange` dan `sortWithinPartitions` pada `(year, app_id, review_id)`, lalu `partitionBy("year")`. Ini membatasi jumlah file kecil, menyeimbangkan ukuran file meskipun PUBG sangat dominan, dan membuat review dari game yang sama berdekatan sehingga filter `app_id` bisa melewati bagian file yang tidak perlu.

### Tabel Gold dan karantina

- **`game_monthly`**: jumlah review dan persentase positif per `app_id` per bulan, di-join dengan `dim_game`.
- **`language_stats`**: jumlah review dan persentase positif per bahasa.
- **`playtime_stats`**: jumlah review dan persentase positif per kelompok jam bermain (`< 1`, `1–10`, `10–50`, `50–100`, `100–500`, `≥ 500` jam), hanya untuk playtime valid dan tidak `playtime_inconsistent`. Kelompok ini berbeda dari kelompok pada notebook analisis.
- **`karantina`**: baris Bronze yang melanggar aturan, beserta array `alasan` (duplikat `review_id`, jumlah tidak valid, `timestamp_updated` sebelum `created`, playtime janggal, teks hanya whitespace, baris CSV rusak). Karantina hanya catatan; baris tidak dibuang dari Silver.
- **`laporan_kualitas`**: jumlah baris dan persentase per alasan karantina.

## Hasil Utama

### Data dan kualitas (Pekan 10)

- Jumlah baris awal: **21.747.371** (22 kolom setelah indeks dihapus).
- Duplikat: **134.927** baris (0,6%), semuanya identik dan berasal dari **Hollow Knight**; setelah deduplikasi tersisa **21.612.444 review**.
- Nilai tidak valid: `votes_funny` 642, `author.num_games_owned` 5, `votes_helpful` 2, `author.num_reviews` 2 (diubah menjadi `null`).
- Missing values tertinggi: `review` 34.470 (0,16%) dan `author.playtime_at_review` 25.682 (0,12%); beberapa kolom playtime lain hanya 2 baris null.
- Nilai waktu tidak konsisten: 1 baris `timestamp_updated < timestamp_created`; 6.188 baris ditandai `playtime_inconsistent` pada Bronze (6.185 setelah deduplikasi).
- Teks hanya whitespace: 6.220 baris `review` (0 untuk `app_name` dan `language`).
- Total baris karantina: **147.959** dari 21.747.371 baris Bronze.
- Rentang `timestamp_created`: **19 November 2010 20:17:16 UTC** hingga **23 Januari 2021 18:24:47 UTC**; 0 null dan 0 di luar rentang valid.
- Distribusi setelah deduplikasi: **87,4%** review merekomendasikan game (18.891.970 `true` vs 2.720.474 `false`); **77,4%** berasal dari pembelian Steam (16.724.509 `true` vs 4.887.935 `false`).
- Game dan bahasa teratas setelah deduplikasi: PUBG 1.644.255 review (7,6%), bahasa Inggris 9.580.668 (44,3%), Mandarin sederhana 3.729.039 (17,3%), Rusia 2.340.950 (10,8%).

### Tabel Parquet dan Delta

- `fact_reviews`: **21.612.444** baris, **35 file**, 3.806,41 MB (dipartisi 2010–2021).
- `dim_game`: **315** baris, 1 file.
- `dim_author`: **12.406.560** baris, 4 file, 99,34 MB.
- Total ukuran Parquet 3.906 MB, sekitar **50,1%** dari ukuran CSV (7.793 MB).
- Tabel Delta `lakehouse/silver/fact_reviews` berisi jumlah dan sidik jari (fingerprint hash) yang sama dengan Parquet: 35 file, ±3.803 MB. Validasi Parquet dan Delta memastikan semua join ke dimensi tidak mengubah jumlah baris review.
- Jumlah review per tahun: 2010: 2.373; 2011: 31.018; 2012: 47.780; 2013: 198.678; 2014: 694.342; 2015: 918.381; 2016: 1.691.309; 2017: 2.667.771; 2018: 2.870.698; 2019: 4.112.306; 2020: 7.818.166; 2021: 559.622.

### Demo Delta `MERGE` (`delta_merge.ipynb`)

- Data sampai 2019: **13.234.656** baris.
- Setelah `MERGE` 2020: **21.052.822** baris (menambah 7.818.166).
- Setelah `MERGE` 2021: **21.612.444** baris (menambah 559.622).
- `MERGE` 2021 diulang tetap 21.612.444 baris (idempoten).
- Riwayat versi Delta: versi 0 `WRITE`, versi 1–2 `MERGE` insert, versi 3 `MERGE` update 559.622 baris; data versi 0 masih bisa dibaca dengan `versionAsOf`.
- Schema enforcement: penulisan kolom `votes_helpful` bertipe array ditolak (`DELTA_FAILED_TO_MERGE_FIELDS`) dan jumlah baris tidak berubah.

### Analisis (`notebooks/analisis/analisis.ipynb`)

Grafik tersimpan di `hasil/analisis_*.png`.

- **Per tahun:** jumlah review naik dari 2.373 (2010) menjadi 7.818.166 (2020); 2020 menyumbang sekitar 36% seluruh review. Persentase positif turun dari 99,3% (2010) ke titik terendah 78,2% (2018), lalu naik lagi ke 91,4% (2020). Data 2010 dan 2021 tidak mencakup satu tahun penuh.
- **Per game (minimal 10.000 review, 209 game):** median persentase positif 93,7%; hanya 10 game di bawah 50%. Tertinggi: The Henry Stickmin Collection (99,0%), Factorio (98,9%), Hades (98,9%). Terendah: NBA 2K18 (29,2%), NBA 2K21 (35,1%), Bless Online (38,0%).
- **Lama bermain:** persentase positif naik dari 70,6% (< 2 jam) ke puncak 91,0% (10–50 jam), lalu turun ke 81,6% (≥ 200 jam). Ini hubungan, bukan sebab-akibat.
- **Per bahasa (10 bahasa terbanyak):** tertinggi bahasa Polandia (94,6%) dan Portugis Brasil (94,3%); terendah Mandarin sederhana (76,9%) dan Korea (84,1%).
- **Pengaruh PUBG:** PUBG memiliki 1.644.255 review (7,6%) dengan hanya 53,9% positif. Tanpa PUBG:
  - kelompok ≥ 200 jam naik dari 81,6% menjadi 90,0%;
  - Mandarin sederhana naik dari 76,9% menjadi 86,6% (22,5% review Mandarin adalah PUBG);
  - titik terendah tahun 2018 naik dari 78,2% menjadi 83,6%.
- Batasan: dataset hanya memuat 315 game dan semua temuan berupa korelasi.

### Benchmark CSV vs Parquet (`benchmark.ipynb`)

Mesin: Intel Core i5-13420H (12 thread), RAM 23 GB, SSD NVMe, Spark lokal dengan heap 4 GB; 3 percobaan, diambil median. CSV berisi 21.747.371 baris mentah, Parquet berisi 21.612.444 baris bersih dengan kolom yang disamakan.

| Tes | CSV (detik) | Parquet (detik) | CSV / Parquet | Alasan utama |
| --- | ---: | ---: | ---: | --- |
| Baca semua kolom | 43,44 | 3,24 | 13,4× | CSV dibaca satu task; Parquet dibaca paralel |
| Filter satu game | 28,23 | 0,23 | 120,7× | Predicate pushdown dan data diurutkan per `app_id` |
| `groupBy` bahasa | 30,45 | 0,49 | 61,9× | Column pruning: hanya kolom `language` yang dibaca |

Rasio untuk query di bawah 1 detik relatif tidak stabil antar-run. Hasil lengkap: `hasil/benchmark_results.csv`.

### Benchmark Pandas vs PySpark (`benchmark_pandas.ipynb`)

Mesin yang sama; Pandas dibatasi memori 12 GB, Spark heap 8 GB; 3 percobaan, median. Tugas: baca data lalu hitung jumlah review dan persentase positif per bahasa. Setiap ukuran CSV dipotong agar berakhir di batas review yang utuh.

| Ukuran CSV | Baris | Pandas semua kolom (detik / GB) | Pandas 2 kolom (detik / GB) | PySpark CSV (detik) | PySpark Parquet (detik) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 GB | 3.092.545 | 7,62 / 2,9 | 3,85 / 0,3 | 3,97 | 0,18 |
| 2 GB | 5.910.761 | 14,88 / 5,4 | 7,20 / 0,3 | 7,84 | 0,20 |
| 4 GB | 12.078.251 | 32,76 / 10,8 | 14,12 / 0,5 | 15,45 | 0,24 |
| 8 GB (asli 7,6 GiB) | 21.747.371 | **memori habis** | 26,22 / 0,7 | 29,08 | 0,67 |

Temuan: Pandas butuh memori sekitar 2,7–2,9× ukuran file saat membaca semua kolom dan gagal pada 8 GB dengan batas 12 GB. Memilih 2 kolom menurunkan memori drastis. PySpark CSV sedikit lebih lambat dari Pandas 2 kolom (3–11%) karena `multiLine` membuat CSV dibaca satu task, tetapi PySpark tidak memuat seluruh data ke RAM; PySpark Parquet sekitar 43× lebih cepat daripada PySpark CSV pada 8 GB. Waktu pembuatan Parquet tidak dihitung. Hasil lengkap: `hasil/benchmark_pandas_results.csv`.

### Benchmark Spark lanjutan (`benchmark_lanjutan.ipynb`)

Mesin yang sama, Spark lokal heap 8 GB, 5 percobaan, median, urutan cara dirotasi dan putaran pertama sebagai pemanasan. Hasil lengkap: `hasil/benchmark_lanjutan_results.csv`.

- **Shuffle partition** (groupBy 12,4 juta `author_steamid`): 8 partisi 2,67 dtk; 64 partisi 2,60 dtk; 200 partisi 2,74 dtk; 1000 partisi 3,53 dtk; 200 partisi dengan AQE 2,82 dtk. 8/64/200 setara; 1000 partisi lebih lambat karena biaya menjalankan task kecil. AQE menggabungkan 200 partisi menjadi 13 tanpa mempercepat di sini.
- **Join** (`fact_reviews` + `dim_game` 315 baris): broadcast join 0,40 dtk; sort-merge join 2,85 dtk; sort-merge tanpa AQE 1,66 dtk. Broadcast sekitar 7× lebih cepat karena tabel kecil disalin ke task dan fakta tidak di-shuffle; sebagian lambatnya sort-merge berasal dari AQE yang menggabungkan 64 partisi menjadi 2.
- **Filter partisi** (tahun 2016, 1.691.309 baris): kolom `year` 0,10 dtk (hanya 3 dari 35 file dibaca lewat partition pruning); rentang timestamp 0,12 dtk (35 file dibuka tetapi baris disaring lewat statistik Parquet); fungsi `year(timestamp)` 0,28 dtk (21,6 juta baris dibaca dulu). Hindari membungkus kolom partisi dengan fungsi di dalam filter.
- **Parquet vs Delta** (isi dan susunan sama): baca semua kolom 3,78 vs 3,98 dtk (setara); filter satu game 0,09 vs 0,23 dtk; groupBy bahasa 0,31 vs 0,54 dtk; keduanya ±3.800 MB dalam 35 file. Delta menambah biaya tetap ±0,14–0,23 dtk untuk membaca log transaksi, tetapi memberi `MERGE`, riwayat versi, dan schema enforcement. Untuk data ini, faktor terbesar adalah strategi join dan cara filter, bukan jumlah shuffle partition.

Tangkapan layar Spark UI untuk query sort-merge join ada di `hasil/spark_ui.png`.

## Keterbatasan

- Semua pemrosesan berjalan pada satu mesin (`local[*]`) sehingga waktu sangat bergantung pada CPU, RAM, dan penyimpanan lokal; hasil benchmark tidak langsung berlaku untuk cluster.
- Dataset hanya memuat 315 game dan merupakan snapshot historis hingga 23 Januari 2021; tahun 2010 dan 2021 tidak mencakup satu tahun penuh.
- Analisis menunjukkan hubungan antar-variabel, bukan sebab-akibat.
- Benchmark memakai heap berbeda antar-notebook (4 GB untuk CSV vs Parquet, 8 GB untuk Spark lanjutan), sehingga angkanya tidak bisa dibandingkan langsung lintas benchmark.
- Karantina hanya mencatat baris bermasalah; baris tersebut tetap ada di Silver dengan nilai bermasalah yang dinormalisasi menjadi `null` atau ditandai kolom khusus.
- Angka pada README berasal dari eksekusi terakhir yang tersimpan di notebook; hasil bisa sedikit berbeda jika dataset, versi Spark, atau opsi pembacaan diubah.

## GitHub

Commit notebook, kode, hasil benchmark, dan dokumentasi — bukan dataset mentah atau direktori output lokal (`parquet/`, `lakehouse/`, `sample/`, `.spark-tmp/`, `.venv/`). Dataset CSV dan ZIP berukuran beberapa GB melampaui batas ukuran file GitHub biasa; bagikan melalui penyimpanan yang ditentukan dosen atau gunakan Git LFS bila diwajibkan.
