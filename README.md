# Steam Reviews — Proyek Big Data

Proyek ini menyiapkan ingestion dan EDA awal dataset ulasan Steam dengan PySpark, sesuai target Pekan 10 pada `pertemuan10.html`: pembacaan data, schema check, dan pemeriksaan missing values. Seluruh pemrosesan data dilakukan dengan Spark DataFrame; dataset tidak dikonversi ke Pandas.

## Berkas

| Berkas | Keterangan |
| --- | --- |
| `steam.ipynb` | Notebook utama Pekan 10: ingestion, schema check, missing values, EDA awal, dan pemeriksaan timestamp. |
| `steam_reviews.csv` | Dataset mentah lokal, sekitar 8,17 GB (8.171.787.229 byte), tidak disimpan di Git. |
| `steam_reviews.csv.zip` | Arsip dataset sekitar 3,19 GB, tidak disimpan di Git. |
| `pertemuan10.html` | Panduan proyek dari perkuliahan. |
| `README.md` | Dokumentasi proyek dan ringkasan hasil. |
| `.venv/` | Environment Python lokal (tidak untuk di-commit). |

## Prasyarat

- Python yang kompatibel dengan versi PySpark yang dipasang. Eksekusi terakhir notebook memakai kernel Python 3.15.x dan Spark/PySpark 4.3.0.
- Java/JDK 17.
- VS Code dengan ekstensi Jupyter, atau Jupyter Notebook/JupyterLab.
- RAM yang cukup untuk `spark.driver.memory = 8g` (disarankan minimal 8 GB tersedia untuk driver) dan ruang disk kosong untuk file CSV serta file sementara Spark.
- Tidak perlu CUDA/GPU; notebook menggunakan CPU melalui Spark lokal (`local[*]`).

## Menjalankan di Windows

1. Buka PowerShell di folder proyek, lalu siapkan virtual environment (lewati langkah ini jika `.venv` sudah tersedia):

   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   python -m pip install --upgrade pip
   python -m pip install pyspark jupyter
   ```

2. Pastikan `steam_reviews.csv` sudah diekstrak dan berada di folder yang sama dengan `steam.ipynb`.

3. Buka `steam.ipynb`, pilih kernel Python dari `.venv` yang memiliki PySpark terpasang, lalu jalankan seluruh cell dari atas ke bawah.

   Alternatif dari terminal:

   ```powershell
   jupyter notebook steam.ipynb
   ```

4. Jika RAM komputer terbatas, turunkan `spark.driver.memory` dan/atau `spark.sql.shuffle.partitions` pada cell pertama sebelum menjalankan notebook.

File berukuran besar sehingga pembacaan CSV dan setiap agregasi dapat memerlukan waktu. Notebook membaca data dengan mode `PERMISSIVE`, `multiLine`, `quote`, dan `escape` agar teks ulasan yang mengandung baris baru atau tanda kutip tidak menggeser baris/kolom.

## Alur Pemrosesan

1. **Persiapan Spark** — `SparkSession` lokal dengan `master("local[*]")`, `spark.driver.memory = 8g`, `spark.sql.shuffle.partitions = 16`, dan timezone sesi UTC.
2. **Schema dan pembacaan CSV** — schema eksplisit untuk 23 kolom (termasuk kolom indeks pertama yang tidak memiliki nama). Setelah dibaca, kolom indeks tanpa nama tersebut dihapus.
3. **Pembersihan awal** — kolom `app_name`, `language`, dan `review` yang berisi string kosong/spasi saja diubah menjadi `null`; tidak ada imputasi nilai.
4. **Schema check** — menampilkan schema hasil pembacaan dan 5 contoh baris.
5. **Missing values** — menghitung jumlah baris dan jumlah null seluruh kolom dalam satu agregasi Spark.
6. **EDA awal** — distribusi `recommended`, 20 game dengan ulasan terbanyak, 20 bahasa terbanyak, dan distribusi `steam_purchase`.
7. **Pemeriksaan timestamp** — memeriksa rentang `timestamp_created` yang valid (epoch detik), serta menghitung nilai null dan di luar rentang.

## Schema Data

Setelah kolom indeks tanpa nama dihapus, DataFrame memiliki **22 kolom**:

| Kolom | Tipe |
| --- | --- |
| `app_id` | integer |
| `app_name` | string |
| `review_id` | long |
| `language` | string |
| `review` | string |
| `timestamp_created` | long |
| `timestamp_updated` | long |
| `recommended` | boolean |
| `votes_helpful` | integer |
| `votes_funny` | integer |
| `weighted_vote_score` | double |
| `comment_count` | integer |
| `steam_purchase` | boolean |
| `received_for_free` | boolean |
| `written_during_early_access` | boolean |
| `author.steamid` | long |
| `author.num_games_owned` | integer |
| `author.num_reviews` | integer |
| `author.playtime_forever` | double |
| `author.playtime_last_two_weeks` | double |
| `author.playtime_at_review` | double |
| `author.last_played` | double |

## Hasil Eksekusi Terakhir

Angka berikut adalah output yang tersimpan pada `steam.ipynb` dari eksekusi terakhir dengan Spark 4.3.0 dan konfigurasi pembacaan di atas. Persentase EDA dihitung terhadap total baris. Hasil dapat berbeda jika dataset atau opsi pembacaan diubah.

### Jumlah baris

**21.747.371 baris** dan 22 kolom setelah indeks dihapus.

### Missing values

| Kolom | Jumlah null | Persentase |
| --- | ---: | ---: |
| `review` | 34.470 | 0,16% |
| `author.playtime_at_review` | 25.682 | 0,12% |
| `votes_funny` | 642 | 0,00%* |
| `author.num_games_owned` | 5 | 0,00%* |
| `votes_helpful` | 2 | 0,00%* |
| `author.num_reviews` | 2 | 0,00%* |
| `author.playtime_forever` | 2 | 0,00%* |
| `author.playtime_last_two_weeks` | 2 | 0,00%* |
| `author.last_played` | 2 | 0,00%* |

\* Persentase dibulatkan ke dua angka desimal oleh notebook; nilai `0.0` berarti kurang dari 0,005%, bukan nol mutlak. Sebanyak 13 kolom lainnya (`app_id`, `app_name`, `review_id`, `language`, `timestamp_created`, `timestamp_updated`, `recommended`, `weighted_vote_score`, `comment_count`, `steam_purchase`, `received_for_free`, `written_during_early_access`, `author.steamid`) memiliki **0 null**.

### Distribusi rekomendasi

| `recommended` | Jumlah | Persentase |
| --- | ---: | ---: |
| `true` | 19.022.610 | 87,47% |
| `false` | 2.724.761 | 12,53% |

### Distribusi pembelian Steam

| `steam_purchase` | Jumlah | Persentase |
| --- | ---: | ---: |
| `true` | 16.842.432 | 77,45% |
| `false` | 4.904.939 | 22,55% |

### 10 game dengan ulasan terbanyak

| Game | Jumlah ulasan | Persentase total |
| --- | ---: | ---: |
| PLAYERUNKNOWN'S BATTLEGROUNDS | 1.644.255 | 7,56% |
| Grand Theft Auto V | 1.019.116 | 4,69% |
| Tom Clancy's Rainbow Six Siege | 841.918 | 3,87% |
| Terraria | 672.815 | 3,09% |
| Garry's Mod | 655.524 | 3,01% |
| Rust | 549.074 | 2,52% |
| Rocket League | 498.565 | 2,29% |
| PAYDAY 2 | 487.747 | 2,24% |
| Among Us | 485.293 | 2,23% |
| The Witcher 3: Wild Hunt | 469.395 | 2,16% |

Notebook menampilkan 20 game teratas; 10 teratas ditampilkan di sini.

### 10 bahasa dengan ulasan terbanyak

| Bahasa | Jumlah ulasan | Persentase total |
| --- | ---: | ---: |
| `english` | 9.635.437 | 44,31% |
| `schinese` | 3.764.967 | 17,31% |
| `russian` | 2.348.900 | 10,80% |
| `brazilian` | 837.524 | 3,85% |
| `spanish` | 813.320 | 3,74% |
| `german` | 752.596 | 3,46% |
| `turkish` | 635.868 | 2,92% |
| `koreana` | 613.632 | 2,82% |
| `french` | 541.751 | 2,49% |
| `polish` | 495.529 | 2,28% |

Notebook menampilkan 20 bahasa teratas; 10 teratas ditampilkan di sini.

### Pemeriksaan timestamp

| Pemeriksaan `timestamp_created` | Hasil |
| --- | --- |
| Timestamp valid paling awal (UTC) | 2010-11-19 20:17:16 |
| Timestamp valid paling akhir (UTC) | 2021-01-23 18:24:47 |
| Jumlah timestamp null | 0 |
| Jumlah timestamp di luar rentang valid | 0 |

Nilai valid didefinisikan sebagai epoch detik antara 1 dan waktu saat notebook dijalankan; timestamp yang nol, negatif, atau melebihi waktu sekarang dihitung terpisah.

## Temuan Utama

- Kualitas dasar data baik: mayoritas kolom tidak memiliki missing values. Missing values hanya terkonsentrasi pada `review` (0,16%) dan `author.playtime_at_review` (0,12%), sisanya sangat kecil.
- Sebanyak **87,47%** ulasan memberi rekomendasi positif, sedangkan **77,45%** ulasan tercatat berasal dari pembelian Steam.
- Bahasa Inggris mendominasi dengan **44,31%** ulasan, diikuti Mandarin Sederhana (**17,31%**) dan Rusia (**10,80%**). Tiga bahasa teratas mencakup sekitar **72,42%** total ulasan.
- Ulasan terkonsentrasi pada sejumlah game populer; **PLAYERUNKNOWN'S BATTLEGROUNDS** menjadi game dengan ulasan terbanyak (**7,56%** dari total), diikuti **Grand Theft Auto V** (**4,69%**).
- `timestamp_created` berada pada rentang November 2010 hingga Januari 2021 tanpa null maupun nilai di luar rentang. Ini menunjukkan dataset merupakan snapshot historis, bukan data hingga saat ini.

## Keterbatasan

- Notebook ini baru mencakup ingestion dan EDA awal Pekan 10; belum ada pipeline ETL produksi, penyimpanan Parquet, visualisasi, atau benchmark performa.
- Pemrosesan berjalan pada satu mesin (`local[*]`), sehingga waktu eksekusi bergantung pada CPU, RAM, dan penyimpanan lokal.
- Missing values baru dihitung dan sebagian dinormalisasi dari string kosong menjadi `null`; belum ada imputasi, deduplikasi `review_id`, atau validasi konsistensi antar-timestamp.
- Pemeriksaan rentang timestamp pada cell 6 baru mencakup `timestamp_created`; `timestamp_updated` dan `author.last_played` belum diperiksa dengan cara yang sama.

## Rencana Selanjutnya (Pekan 11–12)

- Membangun pipeline ETL PySpark: pembersihan teks, penanganan missing values, deduplikasi `review_id`, dan validasi konsistensi timestamp.
- Menyimpan hasil transformasi ke Parquet (opsional dipartisi, misalnya berdasarkan tahun atau bahasa) dan membandingkan kecepatan baca CSV vs Parquet.
- Melakukan benchmark waktu eksekusi untuk pembacaan dan agregasi, dengan mencatat spesifikasi mesin, konfigurasi Spark, dan beberapa kali pengukuran.
- Mengoptimalkan partitioning, caching/persist, dan operasi Spark SQL/DataFrame untuk analisis lanjutan.

## GitHub

Commit notebook dan dokumentasi, bukan dataset mentah atau environment lokal (`.venv`). Dataset CSV dan ZIP berukuran beberapa GB melampaui batas ukuran file GitHub biasa. Bagikan dataset melalui penyimpanan yang ditentukan dosen atau gunakan Git LFS bila memang diwajibkan.
