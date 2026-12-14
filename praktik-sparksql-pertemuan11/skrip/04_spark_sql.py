"""
Kegiatan 4 - Menulis SQL di atas DataFrame.

    python3 skrip/04_spark_sql.py

Pertanyaan yang sama ditulis dua kali: dengan DataFrame API dan dengan
SQL. Lalu dibuktikan bahwa Spark menjalankan KEDUANYA dengan rencana
yang sama persis.
"""
import re

from pyspark.sql import functions as F

from bantu import CSV_SENSOR, SKEMA_SENSOR, buat_spark, judul

spark = buat_spark("P11-SparkSQL")

df = (spark.read.csv(CSV_SENSOR, header=True, schema=SKEMA_SENSOR)
      .filter("suhu IS NOT NULL AND suhu > -900"))

# ===============================================================
judul("a. Mendaftarkan DataFrame sebagai tabel")
# ===============================================================
# Tabel ini hanya hidup selama SparkSession berjalan dan tidak tersimpan
# di mana pun. Berbeda dengan tabel Hive di Pertemuan 6 yang terdaftar
# permanen di metastore.
df.createOrReplaceTempView("sensor")

print("  Tabel yang terdaftar sekarang:")
spark.sql("SHOW TABLES").show(truncate=False)

# ===============================================================
judul("b. Pertanyaan yang sama, dua cara penulisan")
# ===============================================================
print("  DataFrame API:")
hasil_api = (df.groupBy("lokasi")
               .agg(F.round(F.avg("suhu"), 2).alias("rerata"),
                    F.count("*").alias("jumlah"))
               .filter("jumlah > 1000")
               .orderBy(F.desc("rerata")))
hasil_api.show(truncate=False)

print("  SQL:")
hasil_sql = spark.sql("""
    SELECT lokasi,
           ROUND(AVG(suhu), 2) AS rerata,
           COUNT(*)            AS jumlah
    FROM sensor
    GROUP BY lokasi
    HAVING COUNT(*) > 1000
    ORDER BY rerata DESC
""")
hasil_sql.show(truncate=False)

sama = [tuple(r) for r in hasil_api.collect()] == [tuple(r) for r in hasil_sql.collect()]
print(f"  Hasil keduanya identik : {sama}")

# ===============================================================
judul("c. Bukti bahwa rencananya juga sama")
# ===============================================================
# Keduanya diterjemahkan ke pohon rencana yang sama oleh Catalyst,
# sehingga tidak ada versi yang 'lebih cepat' daripada yang lain.
rencana_api = hasil_api._jdf.queryExecution().optimizedPlan().toString()
rencana_sql = hasil_sql._jdf.queryExecution().optimizedPlan().toString()


def tanpa_nomor(rencana):
    """Buang penomoran internal kolom (#31, #32L) agar dua rencana dari
    dua kueri berbeda dapat dibandingkan isinya, bukan nomornya."""
    return re.sub(r"#\d+L?", "#", rencana)


print("  Rencana logis teroptimasi dari jalur DataFrame API:")
print("  " + "\n  ".join(rencana_api.strip().splitlines()[:6]))
print()
print(f"  Dibandingkan apa adanya      : {rencana_api == rencana_sql}")
print(f"  Setelah penomoran diabaikan  : {tanpa_nomor(rencana_api) == tanpa_nomor(rencana_sql)}")
print()
print("  Perbandingan pertama bernilai False hanya karena Spark memberi")
print("  nomor urut berbeda pada kolom hasil tiap kueri (#31, #32L, dan")
print("  seterusnya). Begitu penomoran itu diabaikan, struktur rencananya")
print("  terbukti sama persis.")
print()
print("  Jadi pilihan antara API dan SQL murni soal keterbacaan, bukan")
print("  kecepatan. Pakai SQL bila pertanyaannya memang berbentuk kueri;")
print("  pakai API bila pengolahannya bertahap dan perlu disusun di kode.")

# ===============================================================
judul("d. Yang lebih nyaman ditulis sebagai SQL")
# ===============================================================
spark.sql("""
    SELECT lokasi,
           HOUR(waktu)                                   AS jam,
           ROUND(AVG(suhu), 2)                           AS rerata,
           ROUND(AVG(suhu) - MIN(AVG(suhu)) OVER (PARTITION BY lokasi), 2) AS selisih_dari_terdingin
    FROM sensor
    WHERE lokasi IN ('GH-A', 'GH-B')
    GROUP BY lokasi, HOUR(waktu)
    HAVING jam IN (3, 9, 15, 21)
    ORDER BY lokasi, jam
""").show(truncate=False)

print("  Kueri dengan banyak syarat bertingkat biasanya lebih mudah dibaca")
print("  dalam bentuk SQL daripada sebagai rantai pemanggilan metode.")

# ===============================================================
judul("e. Mencampur keduanya dalam satu alur")
# ===============================================================
# Hasil spark.sql() adalah DataFrame biasa, jadi dapat dilanjutkan
# dengan API, dan sebaliknya.
(spark.sql("SELECT lokasi, suhu FROM sensor WHERE suhu > 33")
      .groupBy("lokasi")
      .agg(F.count("*").alias("jumlah_sangat_panas"))
      .orderBy(F.desc("jumlah_sangat_panas"))
      .show(truncate=False))

print("  Tidak ada batas antara keduanya. Pilih bentuk yang paling jelas")
print("  untuk tiap langkah, bukan yang paling konsisten.")

# ===============================================================
judul("f. Hubungannya dengan Hive di Pertemuan 6")
# ===============================================================
print("  Bahasanya hampir sama, dan banyak kueri HiveQL berjalan apa adanya")
print("  di Spark SQL. Yang berbeda mesin yang menjalankannya:")
print()
print("    Hive  : kueri diterjemahkan menjadi rangkaian pekerjaan")
print("            MapReduce, dan setiap tahap menulis ke HDFS.")
print("    Spark : kueri diterjemahkan menjadi rencana Catalyst, dan hasil")
print("            antartahap ditahan di memori.")
print()
print("  Perbedaan lain yang penting untuk tugas: tabel Hive terdaftar")
print("  permanen di metastore dan dapat dibuka sesi lain, sedangkan")
print("  createOrReplaceTempView hanya hidup selama program berjalan.")
print()

spark.stop()
