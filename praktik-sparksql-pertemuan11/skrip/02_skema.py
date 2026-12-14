"""
Kegiatan 2 - Skema: menebak sendiri atau diberi tahu.

    python3 skrip/02_skema.py

Skema adalah satu-satunya hal yang membedakan DataFrame dari RDD, dan
cara memperolehnya menentukan kecepatan maupun kebenaran hasil.
"""
import time

from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, StringType, StructField,
                               StructType, TimestampType)

from bantu import CSV_SENSOR, SKEMA_SENSOR, buat_spark, judul

spark = buat_spark("P11-Skema")

# ===============================================================
judul("a. Tanpa skema sama sekali: semuanya dianggap teks")
# ===============================================================
polos = spark.read.csv(CSV_SENSOR, header=True)
polos.printSchema()
print("  Semua kolom bertipe string, termasuk suhu. Akibatnya perbandingan")
print("  dilakukan huruf per huruf, bukan menurut nilainya.")

# Dibandingkan dengan "9" sebagai TEKS, bukan sebagai angka.
n_teks = polos.filter(polos.suhu > F.lit("9")).count()
bertipe = spark.read.csv(CSV_SENSOR, header=True, schema=SKEMA_SENSOR)
n_angka = bertipe.filter(bertipe.suhu > F.lit(9.0)).count()

print()
print(f"    suhu > \"9\" sebagai teks  : {n_teks:>8,} baris")
print(f"    suhu > 9 sebagai angka   : {n_angka:>8,} baris")
print()
print("  Seluruh suhu pada data ini berkisar 20 sampai 34, jadi semestinya")
print("  hampir semua baris lolos. Sebagai teks, '20.13' dianggap LEBIH")
print("  KECIL daripada '9', karena huruf '2' datang sebelum '9'.")
print()
print("  Tidak ada pesan kesalahan. Yang keluar hanya jawaban yang salah.")

# ===============================================================
judul("b. inferSchema: Spark menebak sendiri")
# ===============================================================
mulai = time.perf_counter()
ditebak = spark.read.csv(CSV_SENSOR, header=True, inferSchema=True)
ditebak.printSchema()
lama_tebak = time.perf_counter() - mulai
print(f"  waktu sampai skema siap : {lama_tebak:.2f} detik")
print()
print("  Perhatikan kolom cahaya ditebak sebagai integer, padahal di data")
print("  lain kolom yang sama bisa saja berisi nilai pecahan. Tebakan")
print("  dibuat dari isi berkas yang kebetulan ada, bukan dari kesepakatan.")

# ===============================================================
judul("c. Skema eksplisit: kita yang memberi tahu")
# ===============================================================
mulai = time.perf_counter()
diberi = spark.read.csv(CSV_SENSOR, header=True, schema=SKEMA_SENSOR)
lama_beri = time.perf_counter() - mulai
diberi.printSchema()
print(f"  waktu sampai skema siap : {lama_beri:.3f} detik")

print()
print(f"  inferSchema     : {lama_tebak:>6.2f} detik")
print(f"  skema eksplisit : {lama_beri:>6.3f} detik")
if lama_beri > 0:
    print(f"  selisih         : {lama_tebak / lama_beri:>6.0f} kali")
print()
print("  Sebabnya sederhana: inferSchema harus MEMBACA SELURUH BERKAS satu")
print("  kali hanya untuk menebak tipe, lalu membacanya lagi saat diolah.")
print("  Dengan skema eksplisit, berkas cukup dibaca sekali.")
print()
print("  Pada data 100 GB, pembacaan tambahan itu bukan lagi soal detik.")

# ===============================================================
judul("d. Skema eksplisit juga menjaga kebenaran")
# ===============================================================
# Skema yang salah tidak membuat Spark berhenti; ia menghasilkan null.
skema_salah = StructType([
    StructField("waktu", TimestampType(), True),
    StructField("id_sensor", StringType(), True),
    StructField("lokasi", DoubleType(), True),     # sengaja salah
    StructField("suhu", DoubleType(), True),
    StructField("kelembapan", DoubleType(), True),
    StructField("cahaya", DoubleType(), True),
    StructField("kelembapan_tanah", DoubleType(), True),
])
salah = spark.read.csv(CSV_SENSOR, header=True, schema=skema_salah)
n_null = salah.filter(F.col("lokasi").isNull()).count()
print(f"  Kolom lokasi dideklarasikan sebagai angka, padahal isinya 'GH-A'.")
print(f"  Baris yang lokasinya menjadi null : {n_null:,} dari {salah.count():,}")
print()
print("  Spark TIDAK memberi pesan kesalahan. Ia diam-diam mengisi null.")
print("  Inilah jenis kesalahan yang paling berbahaya pada data besar:")
print("  program berjalan sampai selesai, laporannya keluar rapi, dan")
print("  angkanya salah tanpa ada yang tahu.")
print()
print("  Kebiasaan yang menyelamatkan: setelah membaca data, selalu")
print("  periksa jumlah null tiap kolom sebelum mengolahnya.")

# ===============================================================
judul("e. Memeriksa null di semua kolom sekaligus")
# ===============================================================
diberi.select([
    F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in diberi.columns
]).show(truncate=False)

print("  Kolom suhu memang mengandung null: itu baris rusak yang sengaja")
print("  ditanam pada data latihan. Kolom lain seharusnya nol.")
print()

spark.stop()
