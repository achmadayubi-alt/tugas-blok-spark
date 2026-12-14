"""Konfigurasi bersama untuk tugas blok Pertemuan 11-13."""

import os
from pathlib import Path

JAVA_21 = Path(r"C:\Program Files\Eclipse Adoptium\jdk-21.0.13.10002-hotspot")
if JAVA_21.is_dir():
    os.environ["JAVA_HOME"] = str(JAVA_21)
    os.environ["PATH"] = str(JAVA_21 / "bin") + os.pathsep + os.environ.get("PATH", "")

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
OUTPUT = ROOT / "output_tugas_blok"
CSV_SENSOR = DATA / "sensor.csv"
PARQUET_SENSOR = DATA / "sensor_parquet_tugas"
STREAM_INPUT = DATA / "stream_input_tugas"
STREAM_CHECKPOINT = DATA / "stream_checkpoint_tugas"

IDENTITY = "Achmad Ayubi Fario"
NIM = "124203011"
SEED = 124203011

SCHEMA_SENSOR = StructType([
    StructField("waktu", TimestampType(), True),
    StructField("id_sensor", StringType(), True),
    StructField("lokasi", StringType(), True),
    StructField("suhu", DoubleType(), True),
    StructField("kelembapan", DoubleType(), True),
    StructField("cahaya", IntegerType(), True),
    StructField("kelembapan_tanah", DoubleType(), True),
])


def buat_spark(app_name: str) -> SparkSession:
    OUTPUT.mkdir(parents=True, exist_ok=True)
    return (
        SparkSession.builder
        .master("local[2]")
        .appName(app_name)
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )


def baca_sensor(spark: SparkSession):
    return (
        spark.read
        .schema(SCHEMA_SENSOR)
        .option("header", "true")
        .csv(str(CSV_SENSOR))
    )


def cetak_identitas() -> None:
    print(f"IDENTITAS: {IDENTITY} | NIM {NIM}")
