# Kesalahan yang sering muncul

Lingkungan yang dipakai sama dengan Pertemuan 10, jadi masalah pemasangan Java dan
PySpark ada di `troubleshooting.md` paket Pertemuan 10. Berkas ini memuat hal-hal yang
khas Spark SQL.

---

## 1. `ModuleNotFoundError: No module named 'bantu'`

Skrip dijalankan dari dalam folder `skrip`, atau dengan tanda `-I`.

```bash
cd praktik-sparksql-pertemuan11      # benar
python3 skrip/03_dataframe_api.py

cd skrip                             # salah
python3 03_dataframe_api.py
```

Python menambahkan folder tempat skrip berada ke jalur pencarian modul, tetapi tanda
`-I` mematikan perilaku itu. Jalankan tanpa `-I`.

---

## 2. `Path does not exist: data/sensor.csv`

Sama seperti di atas: jalur data ditulis relatif terhadap folder proyek. Bila berkasnya
memang belum ada, buat ulang:

```bash
python3 buat_sensor_csv.py --sensor 20 --hari 1 --output data/sensor.csv
python3 buat_log_gateway.py
```

---

## 3. Angka hasil berbeda dari slide

Wajar untuk **angka waktu**: tiap laptop berbeda, dan pengukuran pertama selalu lebih
lambat karena JVM belum panas. Seluruh skrip sudah memakai pemanasan dan melaporkan
nilai tengah, tetapi selisih antarmesin tetap ada.

Tidak wajar bila yang berbeda adalah **hasil perhitungan** atau **ukuran berkas**. Itu
berarti datanya berbeda; buat ulang dengan perintah di bagian 2, memakai nilai seed
bawaan.

---

## 4. `AnalysisException: Table or view not found: sensor`

`createOrReplaceTempView` hanya hidup selama SparkSession berjalan. Begitu skrip selesai,
tabelnya hilang. Jalankan pendaftaran view di skrip yang sama dengan kuerinya.

Berbeda dengan tabel Hive di Pertemuan 6, yang terdaftar permanen di metastore dan dapat
dibuka sesi lain.

---

## 5. Kolom menjadi null padahal datanya ada

Hampir selalu skema yang tidak cocok dengan isi berkas. Spark tidak memberi pesan
kesalahan; ia mengisi null lalu melanjutkan.

```python
df.select([F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in df.columns]).show()
```

Bila sebuah kolom seluruhnya null, periksa tipe yang Anda deklarasikan untuk kolom itu.

---

## 6. `AnalysisException: cannot resolve 'nama_kolom'`

Tiga sebab tersering:

1. Salah tulis nama kolom, termasuk beda huruf besar kecil.
2. Kolom sudah berganti nama karena `alias()` pada langkah sebelumnya.
3. Berkas CSV dibaca tanpa `header=True`, sehingga kolomnya bernama `_c0`, `_c1`, dan
   seterusnya.

Periksa dengan `df.printSchema()` atau `df.columns`.

---

## 7. `WARN WindowExec: No Partition Defined for Window operation!`

Window function dipakai tanpa `partitionBy`, sehingga seluruh data dipindahkan ke satu
partisi. Pada data besar ini berbahaya.

```python
w = Window.partitionBy("lokasi").orderBy(F.desc("rerata"))   # ada partisinya
w = Window.orderBy(F.desc("rerata"))                          # memicu peringatan
```

Bila Anda memang membutuhkan peringkat atas seluruh data, peringatan itu boleh
diabaikan, asalkan datanya kecil.

---

## 8. `RuntimeWarning: Arrow optimization failed to enable because PyArrow or Pandas is not installed`

Normal, muncul pada skrip 07 saat UDF dipakai. Hasilnya tidak terpengaruh. Bila ingin
menghilangkannya sekaligus mempercepat UDF:

```bash
pip install pandas pyarrow
```

---

## 9. Kueri berjalan sangat lambat padahal datanya kecil

Periksa `spark.sql.shuffle.partitions`. Bawaannya 200, dan pada data beberapa megabita
itu berarti 200 task yang sebagian besar kosong.

```python
.config("spark.sql.shuffle.partitions", "8")
```

Seluruh skrip di paket ini sudah menurunkannya lewat `bantu.buat_spark()`.

---

## 10. `OutOfMemoryError` saat `collect()` atau `show()` dengan banyak baris

`collect()` menarik seluruh data ke driver. Gunakan `show(n)`, `take(n)`, atau tulis
hasilnya ke berkas.

Pada mode `local`, yang menentukan adalah `spark.driver.memory`, bukan
`spark.executor.memory`.

---

## 11. Menulis Parquet gagal: `path already exists`

```python
df.write.mode("overwrite").parquet(folder)
```

Tanpa `mode("overwrite")`, Spark menolak menimpa folder yang sudah ada.

---

## 12. `partitionBy` menghasilkan ribuan folder

Kolom partisi yang dipilih punya terlalu banyak nilai berbeda, misalnya `id_sensor` atau
waktu sampai detik. Hapus foldernya lalu tulis ulang dengan kolom yang nilainya sedikit:

```python
df.withColumn("tanggal", F.to_date("waktu")) \
  .write.mode("overwrite").partitionBy("tanggal").parquet(folder)
```

---

## 13. Spark UI tidak terbuka saat skrip berjalan

Spark UI hanya hidup selama aplikasi berjalan, dan skrip di paket ini berakhir cepat.
Untuk memeriksa tab Stages, sisipkan sebelum `spark.stop()`:

```python
input("Tekan Enter untuk menutup Spark...")
```

Alamatnya tercetak oleh `spark.sparkContext.uiWebUrl`, umumnya
<http://localhost:4040>.

---

## 14. Hasil `reduceByKey` dan `groupByKey` berbeda pada digit terakhir

Bukan kesalahan. Penjumlahan bilangan pecahan tidak bersifat asosiatif, dan kedua cara
menjumlahkan dalam urutan berbeda. Bandingkan dengan toleransi, bukan dengan tanda sama
dengan. Hal ini dibahas pada praktik Pertemuan 10, skrip 08.
