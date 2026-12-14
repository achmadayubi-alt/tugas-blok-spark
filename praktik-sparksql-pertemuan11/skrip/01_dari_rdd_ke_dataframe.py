"""
Kegiatan 1 - Pertanyaan yang sama, dijawab dua kali: dengan RDD dan
dengan DataFrame.

    python3 skrip/01_dari_rdd_ke_dataframe.py

Pertanyaannya persis yang dipakai di Pertemuan 10, Pertemuan 6 (Hive),
dan Pertemuan 5 (MapReduce): berapa rata-rata suhu tiap lokasi.
"""
from pyspark.sql import functions as F

from bantu import CSV_SENSOR, SKEMA_SENSOR, buat_spark, judul, ukur

spark = buat_spark("P11-RDDkeDataFrame")
sc = spark.sparkContext

# ===============================================================
judul("a. Dengan RDD, seperti Pertemuan 10")
# ===============================================================
mentah = sc.textFile(CSV_SENSOR, 8)
kepala = mentah.first()


def jalur_rdd():
    return (mentah
            .filter(lambda b: b != kepala)              # buang baris judul
            .map(lambda b: b.split(","))                # pecah jadi kolom
            .filter(lambda k: k[3] != "" and float(k[3]) > -900)
            .map(lambda k: (k[2], (float(k[3]), 1)))    # (lokasi, (suhu, 1))
            .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
            .mapValues(lambda v: v[0] / v[1])
            .collect())


for lokasi, rerata in sorted(jalur_rdd()):
    print(f"    {lokasi}  {rerata:.2f}")

print()
print("  Enam baris operasi, dan tiga di antaranya hanya untuk mengurus")
print("  bentuk data: membuang baris judul, memecah koma, dan mengubah")
print("  teks menjadi angka. Tidak satu pun berhubungan dengan pertanyaan.")

# ===============================================================
judul("b. Dengan DataFrame")
# ===============================================================


def jalur_df():
    return (spark.read.csv(CSV_SENSOR, header=True, schema=SKEMA_SENSOR)
            .filter("suhu IS NOT NULL AND suhu > -900")
            .groupBy("lokasi")
            .agg(F.avg("suhu").alias("rerata"))
            .collect())


for baris in sorted(jalur_df()):
    print(f"    {baris['lokasi']}  {baris['rerata']:.2f}")

print()
print("  Tiga operasi, dan ketiganya berbicara tentang pertanyaannya:")
print("  saring, kelompokkan, rata-ratakan. Pembacaan koma dan pengubahan")
print("  tipe sudah diurus oleh skema.")

# ===============================================================
judul("c. Hasil sama, waktu berbeda")
# ===============================================================
t_rdd = ukur(jalur_rdd)
t_df = ukur(jalur_df)

print(f"  RDD       : {t_rdd:.2f} detik")
print(f"  DataFrame : {t_df:.2f} detik")
if t_df > 0:
    print(f"  DataFrame lebih cepat {t_rdd / t_df:.1f} kali")

print()
print("  Mengapa DataFrame lebih cepat padahal pekerjaannya sama?")
print("  Pada jalur RDD, isi lambda Python tidak dapat dibaca Spark. Spark")
print("  hanya tahu 'ada fungsi yang harus dijalankan', lalu mengirim")
print("  setiap baris ke proses Python satu per satu.")
print()
print("  Pada jalur DataFrame, Spark mengetahui maksud setiap operasi,")
print("  sehingga dapat menyusun ulang rencananya, membuang kolom yang")
print("  tidak terpakai, dan menjalankan perhitungannya di dalam JVM")
print("  tanpa melewati Python sama sekali.")

# ===============================================================
judul("d. DataFrame tetap RDD di bawahnya")
# ===============================================================
df = spark.read.csv(CSV_SENSOR, header=True, schema=SKEMA_SENSOR)
print(f"  Tipe objek          : {type(df).__name__}")
print(f"  Di bawahnya tetap   : {type(df.rdd).__name__}")
print(f"  Jumlah partisi      : {df.rdd.getNumPartitions()}")
print()
print("  DataFrame bukan pengganti RDD, melainkan lapisan di atasnya.")
print("  Semua istilah Pertemuan 10 tetap berlaku: partisi, task, stage,")
print("  shuffle, lazy evaluation. Yang bertambah adalah skema, dan karena")
print("  ada skema, Spark jadi bisa ikut berpikir.")
print()
print("  Kapan RDD masih dipakai: data yang sama sekali tidak berbentuk")
print("  tabel, atau pekerjaan yang memerlukan kendali penuh atas partisi.")
print("  Di luar itu, DataFrame hampir selalu pilihan yang lebih baik.")
print()

spark.stop()
