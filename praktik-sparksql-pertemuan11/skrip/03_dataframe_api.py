"""
Kegiatan 3 - Operasi DataFrame yang paling sering dipakai.

    python3 skrip/03_dataframe_api.py

Yang perlu diperhatikan: semua operasi di bawah ini TRANSFORMATION, sama
seperti di Pertemuan 10. Tidak ada yang berjalan sampai ada action
seperti show(), collect(), atau count().
"""
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from bantu import CSV_SENSOR, SKEMA_SENSOR, buat_spark, judul

spark = buat_spark("P11-DataFrameAPI")

df = (spark.read.csv(CSV_SENSOR, header=True, schema=SKEMA_SENSOR)
      .filter("suhu IS NOT NULL AND suhu > -900")
      .cache())
df.count()      # action, sekaligus mengisi cache

# ===============================================================
judul("a. Melihat isi dan bentuknya")
# ===============================================================
df.show(5, truncate=False)
print(f"  jumlah baris : {df.count():,}")
print(f"  jumlah kolom : {len(df.columns)}")
print(f"  nama kolom   : {df.columns}")

# ===============================================================
judul("b. select dan filter: memilih kolom dan menyaring baris")
# ===============================================================
(df.select("waktu", "lokasi", "suhu")
   .filter((F.col("lokasi") == "GH-A") & (F.col("suhu") > 32))
   .show(5, truncate=False))

print("  Tiga cara menulis syarat yang sama, pilih yang paling terbaca:")
print('    df.filter(F.col("suhu") > 32)')
print('    df.filter(df.suhu > 32)')
print('    df.filter("suhu > 32")          <- gaya SQL, sering paling pendek')

# ===============================================================
judul("c. withColumn: menambah kolom turunan")
# ===============================================================
(df.withColumn("suhu_f", F.round(F.col("suhu") * 9 / 5 + 32, 1))
   .withColumn("jam", F.hour("waktu"))
   .withColumn("status", F.when(F.col("suhu") > 32, "panas")
                          .when(F.col("suhu") < 22, "dingin")
                          .otherwise("normal"))
   .select("waktu", "lokasi", "suhu", "suhu_f", "jam", "status")
   .show(5, truncate=False))

print("  when/otherwise adalah padanan CASE WHEN di SQL. Pakai ini, jangan")
print("  fungsi Python buatan sendiri; alasannya dibahas di Kegiatan 7.")

# ===============================================================
judul("d. groupBy dan agg: meringkas")
# ===============================================================
(df.groupBy("lokasi")
   .agg(F.count("*").alias("jumlah"),
        F.round(F.avg("suhu"), 2).alias("rerata"),
        F.round(F.min("suhu"), 2).alias("terendah"),
        F.round(F.max("suhu"), 2).alias("tertinggi"),
        F.round(F.stddev("suhu"), 3).alias("simpangan"))
   .orderBy(F.desc("rerata"))
   .show(truncate=False))

print("  Satu groupBy dapat menghitung banyak ringkasan sekaligus, dan")
print("  seluruhnya selesai dalam SATU kali pembacaan data.")

# ===============================================================
judul("e. Mengelompokkan menurut dua kunci")
# ===============================================================
(df.withColumn("jam", F.hour("waktu"))
   .groupBy("lokasi", "jam")
   .agg(F.round(F.avg("suhu"), 2).alias("rerata"))
   .filter("lokasi = 'GH-A' AND jam IN (6, 12, 18, 0)")
   .orderBy("jam")
   .show(truncate=False))

# ===============================================================
judul("f. join: menggabungkan dengan tabel acuan")
# ===============================================================
blok = spark.createDataFrame(
    [("GH-A", "Blok Utara", 120), ("GH-B", "Blok Timur", 95),
     ("GH-C", "Blok Selatan", 140), ("GH-D", "Blok Barat", 110),
     ("GH-E", "Blok Tengah", 160)],
    ["lokasi", "nama_blok", "luas_m2"])

(df.groupBy("lokasi").agg(F.round(F.avg("suhu"), 2).alias("rerata"))
   .join(F.broadcast(blok), "lokasi")        # broadcast: lihat catatan bawah
   .withColumn("rerata_per_100m2", F.round(F.col("rerata") / F.col("luas_m2") * 100, 2))
   .orderBy("lokasi")
   .show(truncate=False))

print("  F.broadcast() dipakai karena tabel blok sangat kecil. Spark akan")
print("  mengirim salinan penuhnya ke setiap executor, sehingga tidak perlu")
print("  shuffle sama sekali. Tanpa broadcast, KEDUA tabel harus diacak")
print("  ulang menurut kunci join, dan itu jauh lebih mahal.")
print()
print("  Patokan: pakai broadcast bila salah satu tabel muat di memori satu")
print("  executor, umumnya di bawah beberapa ratus megabita.")

# ===============================================================
judul("g. Window function: peringkat di dalam kelompok")
# ===============================================================
# Pertanyaan: tiga jam terpanas di tiap lokasi.
# Tanpa window function, ini memerlukan join tabel dengan ringkasannya
# sendiri. Dengan window, cukup satu kali baca.
jam = (df.withColumn("jam", F.hour("waktu"))
         .groupBy("lokasi", "jam")
         .agg(F.round(F.avg("suhu"), 2).alias("rerata")))

w = Window.partitionBy("lokasi").orderBy(F.desc("rerata"))
(jam.withColumn("peringkat", F.row_number().over(w))
    .filter("peringkat <= 3")
    .orderBy("lokasi", "peringkat")
    .show(15, truncate=False))

print("  partitionBy di sini TIDAK sama dengan partisi penyimpanan dari")
print("  Pertemuan 10. Ini menyatakan 'hitung peringkat di dalam tiap")
print("  lokasi', bukan 'simpan data terpisah per lokasi'. Sayangnya Spark")
print("  memakai kata yang sama untuk dua hal berbeda.")
print()

spark.stop()
