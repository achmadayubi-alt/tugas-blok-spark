# Praktik Pertemuan 11 — Spark SQL dan DataFrames

Mata kuliah Pengelolaan Data Berskala Besar (261030607)
Program Studi Teknik Informatika, Universitas Paramadina

Sub-CPMK06-08-03, indikator 1: *Mengimplementasikan pengolahan data terstruktur
menggunakan Spark SQL dan DataFrames.*

---

## 1. Yang akan Anda kerjakan

Delapan skrip, dikerjakan berurutan. Seluruhnya melanjutkan lingkungan yang sudah
dipasang di Pertemuan 10; tidak ada yang perlu dipasang ulang.

| Skrip | Isi | Kegiatan |
|---|---|---|
| `01_dari_rdd_ke_dataframe.py` | Pertanyaan yang sama dijawab dengan RDD dan dengan DataFrame | 1 |
| `02_skema.py` | Tanpa skema, inferSchema, dan skema eksplisit | 2 |
| `03_dataframe_api.py` | select, filter, withColumn, groupBy, join, window | 3 |
| `04_spark_sql.py` | Temp view dan SQL; bukti rencananya sama dengan API | 4 |
| `05_catalyst.py` | Empat tahap rencana, dan apa yang diubah Catalyst | 5 |
| `06_parquet.py` | Ukuran berkas, byte yang dibaca, partitionBy | 6 |
| `07_udf.py` | Mengapa UDF Python memutus optimasi | 7 |
| `08_studi_kasus.py` | Empat pertanyaan nyata atas dua sumber data | 8 |

Setelah itu, mulai kerjakan bagian A dan B dari
`lembar-kerja/Tugas-Blok-Pertemuan-11-13.docx`. Tugas itu berbobot 10% dan dikumpulkan
setelah Pertemuan 13, tetapi dua bagian pertamanya sudah bisa selesai minggu ini.

---

## 2. Menjalankan

### Prasyarat

Sama dengan Pertemuan 10: **Java 17 atau 21**, **Python 3.9 ke atas**, dan PySpark.

```bash
java -version
pip install pyspark      # bila belum terpasang
```

### Menjalankan skrip

Seluruh perintah dijalankan dari folder `praktik-sparksql-pertemuan11`, bukan dari dalam
folder `skrip`, karena jalur datanya relatif terhadap folder itu.

```bash
cd praktik-sparksql-pertemuan11
python3 skrip/01_dari_rdd_ke_dataframe.py
python3 skrip/02_skema.py
python3 skrip/03_dataframe_api.py
python3 skrip/04_spark_sql.py
python3 skrip/05_catalyst.py
python3 skrip/06_parquet.py
python3 skrip/07_udf.py
python3 skrip/08_studi_kasus.py
```

Urutannya bebas. Skrip 06 membuat `data/sensor_parquet`, dan skrip 07 akan membuatnya
sendiri bila belum ada.

---

## 3. Isi paket

```
praktik-sparksql-pertemuan11/
├── README.md                     berkas ini
├── troubleshooting.md            kesalahan yang sering muncul
├── buat_sensor_csv.py            pembuat data sensor (hasilnya sudah disertakan)
├── buat_log_gateway.py           pembuat berkas log (hasilnya sudah disertakan)
├── data/
│   ├── sensor.csv                172.800 baris, 8,6 MB
│   └── log_gateway.txt           300.000 baris, 17 MB
├── skrip/
│   ├── bantu.py                  skema dan fungsi yang dipakai berulang
│   └── 01 sampai 08              delapan skrip latihan
└── lembar-kerja/
    └── Tugas-Blok-Pertemuan-11-13.docx
```

Folder `data/sensor_parquet`, `data/sensor_per_lokasi`, dan `data/ringkasan_per_jam`
akan terbentuk sendiri saat skrip dijalankan. Ketiganya boleh dihapus kapan saja.

---

## 4. Yang harus diamati

**Kegiatan 1 — DataFrame tetap RDD di bawahnya.** Semua istilah Pertemuan 10 masih
berlaku. Yang bertambah hanya skema, dan karena ada skema, Spark jadi bisa ikut berpikir.

**Kegiatan 2 — kesalahan yang tidak memberi pesan.** Tanpa skema, `suhu > "9"` memberi
0 baris, padahal jawaban yang benar 171.929. Program tidak berhenti, tidak ada
peringatan. Inilah jenis kesalahan yang paling berbahaya pada data besar.

**Kegiatan 4 — API dan SQL menghasilkan rencana yang sama.** Perbandingan apa adanya
memberi `False` hanya karena penomoran internal kolom berbeda; setelah penomoran itu
diabaikan, hasilnya `True`.

**Kegiatan 5 — pemangkasan kolom terlihat di rencana FISIK.** Pada rencana logis
teroptimasi, baris `Relation` masih menyebut semua kolom. Yang harus dibaca adalah baris
`FileScan`, khususnya `ReadSchema` dan `PushedFilters`.

**Kegiatan 6 — byte yang dibaca, bukan waktu.** CSV membaca 9.094.826 byte, Parquet
85.554 byte, untuk pertanyaan yang sama. Angka itu diambil dari penghitung bawaan Spark
lewat REST API, dan tidak bergantung pada kecepatan laptop.

**Kegiatan 7 — alasan menghindari UDF bukan kecepatan.** Selisih waktunya hanya sekitar
1,8 kali pada data sekecil ini. Alasan sebenarnya: `PushedFilters` menjadi kosong, karena
Catalyst tidak dapat melihat isi fungsi Python.

---

## 5. Catatan versi dan hal yang perlu diluruskan

Materi dan seluruh keluaran di slide diuji dengan:

| Komponen | Versi yang diuji |
|---|---|
| PySpark | 4.3.0 |
| Java | OpenJDK 21 |
| Python | 3.13 |

Tiga hal yang sering keliru di tutorial lain, dan sengaja diluruskan di paket ini:

1. **"CSV tidak punya PushedFilters."** Tidak benar pada Spark 4; penyaringan diturunkan
   ke pembaca CSV juga. Pembedanya ada pada `Batched: true` versus `Batched: false`, dan
   akibatnya terlihat pada jumlah byte yang dibaca.
2. **"UDF sepuluh kali lebih lambat."** Pada data kuliah ini terukur hanya 1,8 kali.
   Alasan yang benar adalah hilangnya pushdown, bukan angka itu.
3. **"Pemangkasan kolom terlihat di optimized logical plan."** Tidak; baris `Relation` di
   sana masih menyebut semua kolom.

Bila PySpark menampilkan peringatan `Arrow optimization failed to enable because PyArrow
or Pandas is not installed` saat skrip 07 berjalan, itu normal. Peringatan itu hanya
muncul karena UDF dijalankan tanpa pandas, dan tidak memengaruhi hasil.

---

## 6. Catatan untuk dosen pengampu

* Seluruh skrip **sudah dijalankan dan keluarannya diperiksa** dengan versi di atas.
  Keluaran terminal yang ditampilkan di slide adalah keluaran sungguhan.
* Beberapa temuan sengaja tidak disederhanakan karena justru bernilai diajarkan: `sortBy`
  yang melanggar aturan kemalasan (Pertemuan 10), penjumlahan pecahan yang tidak
  asosiatif, dan ketiga salah kaprah di bagian 5 di atas.
* Angka waktu akan berbeda di tiap mesin. Angka ukuran berkas dan byte yang dibaca
  seharusnya sama, karena datanya sama.
* Tugas blok 11-13 adalah **satu** tugas untuk tiga pertemuan sesuai RPS, bukan tiga
  tugas. Rubrik bagian A dan B ada di dua slide terakhir deck; bagian C, D, dan E
  sebaiknya dirinci saat materi Pertemuan 12 dan 13 sudah disusun.

---

## 7. Rujukan

* Chambers, B., & Zaharia, M. (2018). *Spark: The Definitive Guide*. O'Reilly Media.
* Damji, J., dkk. (2020). *Learning Spark*, edisi ke-2. O'Reilly Media.
* Spark SQL Guide — <https://spark.apache.org/docs/latest/sql-programming-guide.html>
* Performance Tuning — <https://spark.apache.org/docs/latest/sql-performance-tuning.html>
* Armbrust, M., dkk. (2015). Spark SQL: Relational Data Processing in Spark. SIGMOD 2015.
* Apache Parquet — <https://parquet.apache.org/docs/>
