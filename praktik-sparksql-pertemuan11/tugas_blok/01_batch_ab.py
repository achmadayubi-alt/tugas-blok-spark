"""Bagian A dan B: Spark SQL/DataFrames, Parquet, dan rencana eksekusi."""

import json
import shutil
import urllib.request
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common import (
    CSV_SENSOR,
    IDENTITY,
    NIM,
    OUTPUT,
    PARQUET_SENSOR,
    SCHEMA_SENSOR,
    baca_sensor,
    buat_spark,
    cetak_identitas,
)


def ukuran_folder(path: Path) -> int:
    if path.is_file():
        return path.stat().st_size
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file())


def spark_ui_json(spark, suffix: str):
    base = spark.sparkContext.uiWebUrl
    app_id = json.load(urllib.request.urlopen(f"{base}/api/v1/applications"))[0]["id"]
    url = f"{base}/api/v1/applications/{app_id}/{suffix}"
    return json.load(urllib.request.urlopen(url))


def input_bytes(spark) -> int:
    return sum(stage.get("inputBytes", 0) for stage in spark_ui_json(spark, "stages"))


def main() -> None:
    spark = buat_spark("TugasBlok-A-B")
    spark.sparkContext.setLogLevel("WARN")
    cetak_identitas()

    df = baca_sensor(spark)
    print("\n=== A1. SKEMA EKSPLISIT ===")
    df.printSchema()

    null_counts = df.select([
        F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in df.columns
    ]).collect()[0].asDict()
    print("\nJumlah null per kolom:")
    for column, count in null_counts.items():
        print(f"{column}: {count:,}")

    shutil.rmtree(PARQUET_SENSOR, ignore_errors=True)
    df.write.mode("overwrite").parquet(str(PARQUET_SENSOR))
    csv_bytes = ukuran_folder(CSV_SENSOR)
    parquet_bytes = ukuran_folder(PARQUET_SENSOR)
    print(f"\nUkuran CSV: {csv_bytes:,} byte")
    print(f"Ukuran Parquet: {parquet_bytes:,} byte")
    print(f"Rasio CSV/Parquet: {csv_bytes / parquet_bytes:.2f}x")

    valid = df.filter("suhu IS NOT NULL AND suhu > -900")
    print("\n=== A2. TIGA PERTANYAAN ===")

    q1 = (
        valid.groupBy("lokasi")
        .agg(
            F.round(F.avg("suhu"), 2).alias("rerata_suhu"),
            F.round(F.stddev("suhu"), 2).alias("simpangan_suhu"),
            F.count("*").alias("jumlah"),
        )
        .orderBy(F.desc("rerata_suhu"))
    )
    print("\nQ1. Lokasi mana paling panas dan paling tidak stabil?")
    q1.show(truncate=False)

    q2 = (
        valid.withColumn("jam", F.hour("waktu"))
        .groupBy("lokasi", "jam")
        .agg(F.round(F.avg("suhu"), 2).alias("rerata_suhu"))
        .filter("jam IN (0, 6, 12, 18)")
        .orderBy("lokasi", "jam")
    )
    print("\nQ2. Pola suhu pada empat jam per lokasi?")
    q2.show(20, truncate=False)

    q3 = (
        valid.withColumn("jam", F.hour("waktu"))
        .groupBy("lokasi", "jam")
        .agg(F.round(F.avg("suhu"), 2).alias("rerata_suhu"))
        .withColumn(
            "peringkat",
            F.row_number().over(
                Window.partitionBy("lokasi").orderBy(F.desc("rerata_suhu"))
            ),
        )
        .filter("peringkat <= 3")
        .orderBy("lokasi", "peringkat")
    )
    print("\nQ3. Tiga jam terpanas di tiap lokasi?")
    q3.show(15, truncate=False)

    valid.createOrReplaceTempView("sensor")
    sql_result = spark.sql(
        """
        SELECT lokasi,
               ROUND(AVG(suhu), 2) AS rerata_suhu,
               ROUND(STDDEV(suhu), 2) AS simpangan_suhu,
               COUNT(*) AS jumlah
        FROM sensor
        WHERE suhu IS NOT NULL AND suhu > -900
        GROUP BY lokasi
        ORDER BY rerata_suhu DESC
        """
    )
    api_rows = [tuple(r) for r in q1.collect()]
    sql_rows = [tuple(r) for r in sql_result.collect()]
    print(f"\nQ1 API vs SQL identik: {api_rows == sql_rows}")

    print("\n=== B. EXPLAIN CSV DAN PARQUET ===")
    csv_query = (
        spark.read.schema(SCHEMA_SENSOR)
        .option("header", "true")
        .csv(str(CSV_SENSOR))
        .select("suhu")
        .filter("suhu > 33")
    )
    par_query = spark.read.parquet(str(PARQUET_SENSOR)).select("suhu").filter("suhu > 33")
    print("\nCSV explain(True):")
    csv_query.explain(True)
    print("\nParquet explain(True):")
    par_query.explain(True)

    before = input_bytes(spark)
    csv_query.count()
    csv_input = input_bytes(spark) - before
    before = input_bytes(spark)
    par_query.count()
    parquet_input = input_bytes(spark) - before
    print(f"\nInput CSV: {csv_input:,} byte")
    print(f"Input Parquet: {parquet_input:,} byte")

    stage_query = (
        valid.select("lokasi", "suhu")
        .filter("lokasi = 'GH-A' AND suhu > 30")
        .groupBy("lokasi")
        .agg(F.avg("suhu").alias("rerata"))
    )
    print("\nPhysical plan untuk stage/shuffle:")
    stage_query.explain()
    before_stage_count = len(spark_ui_json(spark, "stages"))
    stage_query.collect()
    after_stage_count = len(spark_ui_json(spark, "stages"))
    stage_count = after_stage_count - before_stage_count
    print(f"Stage terdaftar pada aplikasi: {stage_count}")

    metrics = {
        "identity": {"name": IDENTITY, "nim": NIM},
        "rows": valid.count(),
        "null_counts": null_counts,
        "csv_bytes": csv_bytes,
        "parquet_bytes": parquet_bytes,
        "csv_input_bytes": csv_input,
        "parquet_input_bytes": parquet_input,
        "api_sql_identical": api_rows == sql_rows,
        "stage_count": stage_count,
        "q1": [dict(r.asDict()) for r in q1.collect()],
        "q2": [dict(r.asDict()) for r in q2.collect()],
        "q3": [dict(r.asDict()) for r in q3.collect()],
    }
    OUTPUT.mkdir(parents=True, exist_ok=True)
    (OUTPUT / "batch_ab.json").write_text(
        json.dumps(metrics, indent=2, default=str), encoding="utf-8"
    )
    print(f"\nMetrik disimpan: {OUTPUT / 'batch_ab.json'}")
    spark.stop()


if __name__ == "__main__":
    main()
