"""
Kegiatan 7 - UDF Python: mengapa sebaiknya dihindari.

    python3 skrip/07_udf.py

UDF (user defined function) memungkinkan kita memakai fungsi Python
sendiri di dalam DataFrame. Terlihat praktis, dan justru karena itu
sering dipakai di tempat yang seharusnya memakai fungsi bawaan.
"""
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DoubleType, StringType

from bantu import PARQUET_SENSOR, buat_spark, judul, pastikan_parquet, ukur

spark = buat_spark("P11-UDF")
df = pastikan_parquet(spark).filter("suhu IS NOT NULL").cache()
df.count()


# ===============================================================
judul("a. Dua cara menghitung hal yang sama")
# ===============================================================
@F.udf(DoubleType())
def ke_fahrenheit_udf(c):
    """Fungsi Python biasa, dijalankan baris demi baris."""
    return None if c is None else c * 9 / 5 + 32


def pakai_udf():
    return df.withColumn("f", ke_fahrenheit_udf("suhu")).agg(F.avg("f")).collect()


def pakai_bawaan():
    return df.withColumn("f", F.col("suhu") * 9 / 5 + 32).agg(F.avg("f")).collect()


print(f"  hasil UDF    : {pakai_udf()[0][0]:.4f}")
print(f"  hasil bawaan : {pakai_bawaan()[0][0]:.4f}")
print("  Hasilnya sama. Yang berbeda cara mengerjakannya.")

t_udf = ukur(pakai_udf)
t_bawaan = ukur(pakai_bawaan)
print()
print(f"  UDF Python    : {t_udf:.2f} detik")
print(f"  fungsi bawaan : {t_bawaan:.2f} detik")
if t_bawaan > 0:
    print(f"  selisih       : {t_udf / t_bawaan:.1f} kali")
print()
print("  Pada data sekecil ini selisih waktunya belum besar. Jangan")
print("  menyimpulkan dari angka ini saja; alasan sesungguhnya ada di")
print("  bagian berikut, dan sifatnya tidak bergantung ukuran data.")


# ===============================================================
judul("b. Alasan sebenarnya: Catalyst buta terhadap isi UDF")
# ===============================================================
@F.udf(BooleanType())
def panas_udf(s):
    return s is not None and s > 33.0


# Dibaca ulang langsung dari Parquet, TANPA cache. Bila memakai df yang
# sudah di-cache, rencananya berhenti di InMemoryTableScan dan perbedaan
# yang mau ditunjukkan justru tidak kelihatan.
segar = pastikan_parquet(spark)

print("  Penyaringan dengan fungsi bawaan:")
segar.filter(F.col("suhu") > 33.0).select("suhu").explain()

print()
print("  Penyaringan yang sama lewat UDF:")
segar.filter(panas_udf("suhu")).select("suhu").explain()

print()
print("  Bandingkan baris PushedFilters pada keduanya.")
print()
print("  Dengan fungsi bawaan, syarat suhu > 33 diturunkan sampai ke")
print("  pembaca Parquet, sehingga blok data yang tidak mungkin memenuhi")
print("  syarat dilewati tanpa dibuka.")
print()
print("  Dengan UDF, PushedFilters KOSONG. Spark hanya melihat 'ada fungsi")
print("  Python bernama panas_udf', tanpa tahu isinya. Akibatnya seluruh")
print("  data harus dibaca, dikirim ke proses Python satu per satu, dan")
print("  baru disaring setelah kembali. Langkah itu muncul sebagai")
print("  BatchEvalPython pada rencana.")
print()
print("  Inilah alasan yang sesungguhnya, dan ia tetap berlaku pada data")
print("  10 GB maupun 10 TB.")

# ===============================================================
judul("c. Fungsi bawaan jauh lebih lengkap daripada dugaan")
# ===============================================================
print("  Sebelum menulis UDF, periksa dulu daftar fungsi bawaan.")
print(f"  Jumlah fungsi yang terdaftar di Spark SQL : {spark.sql('SHOW FUNCTIONS').count()}")
print()
print("  Beberapa yang sering dikira harus ditulis sendiri:")
contoh = [
    ("teks", "upper, lower, trim, substring, split, concat_ws, regexp_replace"),
    ("waktu", "year, month, hour, date_trunc, datediff, to_timestamp"),
    ("angka", "round, abs, sqrt, pow, greatest, least"),
    ("syarat", "when/otherwise, coalesce, nvl, nullif"),
    ("larik", "array, explode, size, array_contains"),
    ("statistik", "avg, stddev, percentile_approx, corr, skewness"),
]
for kelompok, isi in contoh:
    print(f"    {kelompok:10s}: {isi}")

# ===============================================================
judul("d. Contoh: menguraikan baris log tanpa satu pun UDF")
# ===============================================================
# Bentuk baris log:
#   2026-09-01 00:00:03 INFO gw-02 S014 payload diterima 7 byte
log = spark.read.text("data/log_gateway.txt")

terurai = (log
           .withColumn("bagian", F.split(F.col("value"), " "))
           .select(
               F.to_timestamp(F.concat_ws(" ", F.col("bagian")[0], F.col("bagian")[1])).alias("waktu"),
               F.col("bagian")[2].alias("level"),
               F.col("bagian")[3].alias("gateway"),
               F.col("bagian")[4].alias("id_sensor"),
               F.element_at(F.col("bagian"), -2).cast("int").alias("ukuran_byte")))

terurai.show(5, truncate=False)

(terurai.groupBy("level")
        .agg(F.count("*").alias("jumlah"),
             F.round(F.avg("ukuran_byte"), 1).alias("rerata_byte"))
        .orderBy(F.desc("jumlah"))
        .show(truncate=False))

print("  Seluruh penguraian di atas memakai fungsi bawaan: split,")
print("  concat_ws, to_timestamp, element_at, cast. Tidak ada satu pun")
print("  baris Python yang dijalankan per baris data.")

# ===============================================================
judul("e. Kapan UDF memang tidak terhindarkan")
# ===============================================================
print("  1. Memanggil pustaka Python yang tidak ada padanannya di Spark,")
print("     misalnya model machine learning yang sudah terlatih.")
print("  2. Aturan bisnis berbelit yang tidak terwakili oleh kombinasi")
print("     fungsi bawaan.")
print()
print("  Bila memang harus, dua hal yang meringankan:")
print("  - Pasang pandas dan pyarrow, lalu pakai pandas UDF. Data dikirim")
print("    ke Python per blok, bukan per baris, dan biasanya jauh lebih")
print("    cepat daripada UDF biasa.")
print("  - Saring data SEBELUM memanggil UDF, bukan sesudahnya, supaya")
print("    yang melewati Python sesedikit mungkin.")
print()

spark.stop()
