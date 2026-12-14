"""
Kegiatan 8 - Studi kasus: menjawab empat pertanyaan nyata.

    python3 skrip/08_studi_kasus.py

Dua sumber data digabungkan: pembacaan sensor dan log gateway. Inilah
bentuk pekerjaan yang diminta pada tugas blok 11-13, dalam ukuran kecil.
"""
from pyspark.sql import functions as F

from bantu import (CSV_SENSOR, LOG, SKEMA_SENSOR, buat_spark, judul)

spark = buat_spark("P11-StudiKasus")

# ---------------------------------------------------------------
# Menyiapkan kedua sumber data
# ---------------------------------------------------------------
sensor = (spark.read.csv(CSV_SENSOR, header=True, schema=SKEMA_SENSOR)
          .withColumn("rusak", F.col("suhu").isNull() | (F.col("suhu") <= -900))
          .cache())

log = (spark.read.text(LOG)
       .withColumn("b", F.split("value", " "))
       .select(
           F.to_timestamp(F.concat_ws(" ", F.col("b")[0], F.col("b")[1])).alias("waktu"),
           F.col("b")[2].alias("level"),
           F.col("b")[3].alias("gateway"),
           F.col("b")[4].alias("id_sensor"),
           F.element_at(F.col("b"), -2).cast("int").alias("ukuran_byte"))
       .cache())

sensor.createOrReplaceTempView("sensor")
log.createOrReplaceTempView("log")

print(f"  baris sensor : {sensor.count():,}")
print(f"  baris log    : {log.count():,}")

# ===============================================================
judul("Pertanyaan 1. Seberapa buruk kualitas data tiap lokasi?")
# ===============================================================
spark.sql("""
    SELECT lokasi,
           COUNT(*)                                            AS total,
           SUM(CASE WHEN rusak THEN 1 ELSE 0 END)              AS rusak,
           ROUND(100.0 * SUM(CASE WHEN rusak THEN 1 ELSE 0 END) / COUNT(*), 3) AS persen_rusak
    FROM sensor
    GROUP BY lokasi
    ORDER BY persen_rusak DESC
""").show(truncate=False)

print("  Angka inilah yang harus masuk ke bagian kualitas data pada")
print("  laporan, bukan kalimat 'data sudah dibersihkan'.")

# ===============================================================
judul("Pertanyaan 2. Apakah sensor yang sering error juga sering")
# ===============================================================
# Menggabungkan dua sumber: jumlah ERROR dari log, dan jumlah baris
# rusak dari data sensor, untuk id_sensor yang sama.
error_log = (log.filter("level = 'ERROR'")
                .groupBy("id_sensor").agg(F.count("*").alias("error_log")))

rusak_sensor = (sensor.groupBy("id_sensor")
                .agg(F.sum(F.col("rusak").cast("int")).alias("baris_rusak"),
                     F.count("*").alias("total_baris")))

gabung = (error_log.join(rusak_sensor, "id_sensor", "inner")
          .withColumn("persen_rusak",
                      F.round(100.0 * F.col("baris_rusak") / F.col("total_baris"), 3))
          .orderBy(F.desc("error_log")))

gabung.show(8, truncate=False)

korelasi = gabung.stat.corr("error_log", "baris_rusak")
print(f"  Korelasi antara jumlah ERROR di log dan jumlah baris rusak : {korelasi:.3f}")
print()
print("  Tafsirkan dengan hati-hati. Pada data latihan ini keduanya")
print("  dibangkitkan secara terpisah, jadi korelasi yang mendekati nol")
print("  memang yang diharapkan. Pada data sungguhan, korelasi tinggi")
print("  akan menjadi petunjuk bahwa sensor bermasalah terlihat dari dua")
print("  sisi sekaligus.")

# ===============================================================
judul("Pertanyaan 3. Jam berapa greenhouse paling panas?")
# ===============================================================
spark.sql("""
    SELECT HOUR(waktu)            AS jam,
           ROUND(AVG(suhu), 2)    AS rerata,
           ROUND(MAX(suhu), 2)    AS tertinggi,
           COUNT(*)               AS jumlah
    FROM sensor
    WHERE NOT rusak
    GROUP BY HOUR(waktu)
    ORDER BY rerata DESC
    LIMIT 5
""").show(truncate=False)

print("  Pertanyaan yang sama pernah dijawab dengan MapReduce di")
print("  Pertemuan 5, Hive di Pertemuan 6, dan RDD di Pertemuan 10.")
print("  Bandingkan panjang kodenya.")

# ===============================================================
judul("Pertanyaan 4. Gateway mana yang paling sibuk, per jam?")
# ===============================================================
sibuk = spark.sql("""
    SELECT gateway,
           HOUR(waktu)                       AS jam,
           COUNT(*)                          AS pesan,
           ROUND(SUM(ukuran_byte) / 1024, 1) AS kilobyte
    FROM log
    GROUP BY gateway, HOUR(waktu)
""")
sibuk.createOrReplaceTempView("sibuk")

spark.sql("""
    SELECT gateway, jam, pesan, kilobyte
    FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY gateway ORDER BY pesan DESC) AS r
          FROM sibuk)
    WHERE r = 1
    ORDER BY pesan DESC
""").show(truncate=False)

# ===============================================================
judul("Menyimpan hasil untuk dipakai lagi")
# ===============================================================
# Hasil ringkasan ditulis sebagai Parquet, bukan CSV, karena akan
# dibaca kembali oleh program lain, bukan oleh manusia.
ringkasan = spark.sql("""
    SELECT lokasi,
           HOUR(waktu)         AS jam,
           ROUND(AVG(suhu), 3) AS rerata_suhu,
           COUNT(*)            AS jumlah
    FROM sensor WHERE NOT rusak
    GROUP BY lokasi, HOUR(waktu)
""")

tujuan = "data/ringkasan_per_jam"
ringkasan.coalesce(1).write.mode("overwrite").parquet(tujuan)

print(f"  Tersimpan di {tujuan}")
print(f"  jumlah baris ringkasan : {ringkasan.count()}")
print()
print("  coalesce(1) dipakai agar hasilnya satu berkas, bukan delapan")
print("  berkas kecil. Ini aman HANYA karena hasil ringkasannya kecil.")
print("  Jangan memakai coalesce(1) pada data besar: seluruh data akan")
print("  dipaksa melewati satu task.")
print()
print("  Periksa hasilnya:")
spark.read.parquet(tujuan).orderBy("lokasi", "jam").show(5, truncate=False)

spark.stop()
