"""Bagian C: Structured Streaming dengan window dan watermark."""

import shutil
import threading
import time
from pathlib import Path

from pyspark.sql import functions as F

from common import (
    CSV_SENSOR,
    OUTPUT,
    SCHEMA_SENSOR,
    STREAM_CHECKPOINT,
    STREAM_INPUT,
    buat_spark,
    cetak_identitas,
)


def isi_stream(input_dir: Path, jumlah_chunk: int = 30) -> None:
    shutil.rmtree(input_dir, ignore_errors=True)
    input_dir.mkdir(parents=True)
    lines = CSV_SENSOR.read_text(encoding="utf-8").splitlines()[1:]
    chunk_size = 120
    for i in range(jumlah_chunk):
        start = i * chunk_size
        chunk = lines[start:start + chunk_size]
        if not chunk:
            break
        (input_dir / f"chunk_{i:03d}.csv").write_text(
            "\n".join(chunk) + "\n", encoding="utf-8"
        )
        time.sleep(1.0)


def main() -> None:
    spark = buat_spark("TugasBlok-C")
    spark.sparkContext.setLogLevel("WARN")
    cetak_identitas()
    shutil.rmtree(STREAM_CHECKPOINT, ignore_errors=True)

    producer = threading.Thread(
        target=isi_stream, args=(STREAM_INPUT,), daemon=True
    )
    producer.start()

    stream = (
        spark.readStream
        .schema(SCHEMA_SENSOR)
        .option("header", "false")
        .csv(str(STREAM_INPUT))
    )

    windowed = (
        stream
        .withWatermark("waktu", "5 minutes")
        .groupBy(F.window("waktu", "10 minutes"), "lokasi")
        .agg(
            F.round(F.avg("suhu"), 2).alias("rerata_suhu"),
            F.count("*").alias("jumlah"),
        )
    )

    evidence = OUTPUT / "streaming_evidence.txt"
    evidence.write_text("", encoding="utf-8")

    def foreach_batch(batch_df, batch_id):
        with evidence.open("a", encoding="utf-8") as f:
            rows = (
                batch_df.orderBy("window.start", "lokasi")
                .collect()
            )
            if not rows:
                return
            f.write(f"\n=== BATCH {batch_id} ===\n")
            for row in rows[-10:]:
                line = str(row.asDict())
                print(line)
                f.write(line + "\n")

    query = (
        windowed.writeStream
        .foreachBatch(foreach_batch)
        .outputMode("update")
        .trigger(processingTime="1 second")
        .option("checkpointLocation", str(STREAM_CHECKPOINT))
        .start()
    )

    query.awaitTermination(timeout=90)
    query.stop()
    producer.join(timeout=2)
    print(f"Bukti streaming disimpan: {evidence}")
    spark.stop()


if __name__ == "__main__":
    main()
