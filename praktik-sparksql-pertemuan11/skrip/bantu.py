"""Potongan yang dipakai berulang oleh skrip Pertemuan 11.

Dipisahkan ke berkas sendiri supaya skrip latihan tidak diawali sepuluh
baris persiapan yang sama. Bacalah berkas ini sekali, lalu abaikan.
"""
import statistics
import time

from pyspark.sql import SparkSession
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType, TimestampType)

# Skema data sensor greenhouse, dipakai di hampir semua skrip.
# Kolom: waktu, id_sensor, lokasi, suhu, kelembapan, cahaya, kelembapan_tanah
SKEMA_SENSOR = StructType([
    StructField("waktu", TimestampType(), True),
    StructField("id_sensor", StringType(), True),
    StructField("lokasi", StringType(), True),
    StructField("suhu", DoubleType(), True),
    StructField("kelembapan", DoubleType(), True),
    StructField("cahaya", IntegerType(), True),
    StructField("kelembapan_tanah", DoubleType(), True),
])

CSV_SENSOR = "data/sensor.csv"
PARQUET_SENSOR = "data/sensor_parquet"
LOG = "data/log_gateway.txt"


def buat_spark(nama, inti=2, partisi_shuffle=8):
    """SparkSession untuk latihan.

    spark.sql.shuffle.partitions sengaja diturunkan dari bawaannya, 200,
    menjadi 8. Pada data beberapa megabita, 200 partisi berarti 200 task
    yang sebagian besar kosong, dan biaya penjadwalannya mengalahkan
    manfaat paralelisme.
    """
    spark = (SparkSession.builder
             .master(f"local[{inti}]")
             .appName(nama)
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.shuffle.partitions", str(partisi_shuffle))
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def judul(t):
    print(f"\n{'-' * 64}\n  {t}\n{'-' * 64}")


def ukur(fungsi, ulang=3):
    """Jalankan sekali sebagai pemanasan, lalu ukur beberapa kali.

    Pengukuran pertama pada program Spark selalu jauh lebih lambat karena
    JVM baru memanas dan proses pekerja Python baru dinyalakan. Yang
    dikembalikan nilai tengah, bukan yang tercepat atau yang pertama.
    """
    fungsi()
    waktu = []
    for _ in range(ulang):
        mulai = time.perf_counter()
        fungsi()
        waktu.append(time.perf_counter() - mulai)
    return statistics.median(waktu)


def ukuran_byte(path):
    """Ukuran berkas, atau total isi folder bila path berupa folder."""
    import os
    if os.path.isfile(path):
        return os.path.getsize(path)
    return sum(os.path.getsize(os.path.join(akar, f))
               for akar, _, berkas in os.walk(path) for f in berkas)


def rapi(byte):
    for satuan in ("byte", "KB", "MB", "GB"):
        if byte < 1024 or satuan == "GB":
            return f"{byte:,.0f} {satuan}" if satuan == "byte" else f"{byte:,.1f} {satuan}"
        byte /= 1024


def pastikan_parquet(spark):
    """Pastikan data/sensor_parquet ada; bila belum, buatkan dari CSV.

    Dengan begini skrip 07 tetap dapat dijalankan walau skrip 06 belum
    sempat dijalankan lebih dulu.
    """
    import os
    if not os.path.isdir(PARQUET_SENSOR):
        print(f"  ({PARQUET_SENSOR} belum ada, dibuatkan dari {CSV_SENSOR})")
        (spark.read.csv(CSV_SENSOR, header=True, schema=SKEMA_SENSOR)
              .write.mode("overwrite").parquet(PARQUET_SENSOR))
    return spark.read.parquet(PARQUET_SENSOR)
