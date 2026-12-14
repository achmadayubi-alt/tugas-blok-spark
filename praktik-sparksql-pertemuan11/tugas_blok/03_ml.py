"""Bagian D: regresi suhu dengan pembagian waktu kronologis."""

import json

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import (
    OneHotEncoder,
    StringIndexer,
    VectorAssembler,
)
from pyspark.ml.regression import LinearRegression
from pyspark.sql import functions as F

from common import OUTPUT, baca_sensor, buat_spark, cetak_identitas


def main() -> None:
    spark = buat_spark("TugasBlok-D")
    spark.sparkContext.setLogLevel("WARN")
    cetak_identitas()

    data = (
        baca_sensor(spark)
        .filter("suhu IS NOT NULL AND suhu > -900")
        .withColumn("jam", F.hour("waktu"))
        .withColumn("hari", F.dayofweek("waktu"))
    )
    min_time, max_time = data.select(
        F.min("waktu").alias("min_time"),
        F.max("waktu").alias("max_time"),
    ).first()
    cutoff = min_time + (max_time - min_time) * 0.8

    train = data.filter(F.col("waktu") < F.lit(cutoff))
    test = data.filter(F.col("waktu") >= F.lit(cutoff))

    location_index = StringIndexer(
        inputCol="lokasi", outputCol="lokasi_index", handleInvalid="keep"
    )
    location_ohe = OneHotEncoder(
        inputCols=["lokasi_index"], outputCols=["lokasi_ohe"]
    )
    assembler = VectorAssembler(
        inputCols=[
            "jam",
            "hari",
            "kelembapan",
            "cahaya",
            "kelembapan_tanah",
            "lokasi_ohe",
        ],
        outputCol="features",
        handleInvalid="keep",
    )
    regressor = LinearRegression(
        featuresCol="features", labelCol="suhu", predictionCol="prediksi"
    )
    pipeline = Pipeline(stages=[location_index, location_ohe, assembler, regressor])
    model = pipeline.fit(train)
    predictions = model.transform(test)

    evaluator = RegressionEvaluator(
        labelCol="suhu", predictionCol="prediksi"
    )
    rmse = evaluator.setMetricName("rmse").evaluate(predictions)
    mae = evaluator.setMetricName("mae").evaluate(predictions)
    r2 = evaluator.setMetricName("r2").evaluate(predictions)

    mean_train = train.select(F.avg("suhu")).first()[0]
    baseline = test.select(
        F.sqrt(F.avg(F.pow(F.col("suhu") - F.lit(mean_train), 2))).alias("rmse"),
        F.avg(F.abs(F.col("suhu") - F.lit(mean_train))).alias("mae"),
    ).first()

    print(f"Periode latih: {min_time} sampai < {cutoff}")
    print(f"Periode uji: >= {cutoff} sampai {max_time}")
    print(f"Jumlah latih: {train.count():,}")
    print(f"Jumlah uji: {test.count():,}")
    print(f"Rata-rata latih (baseline): {mean_train:.3f}")
    print(f"Model RMSE: {rmse:.3f}")
    print(f"Model MAE: {mae:.3f}")
    print(f"Model R2: {r2:.3f}")
    print(f"Baseline RMSE: {baseline['rmse']:.3f}")
    print(f"Baseline MAE: {baseline['mae']:.3f}")

    metrics = {
        "train_start": str(min_time),
        "train_end_exclusive": str(cutoff),
        "test_start": str(cutoff),
        "test_end": str(max_time),
        "train_rows": train.count(),
        "test_rows": test.count(),
        "mean_train": mean_train,
        "model": {"rmse": rmse, "mae": mae, "r2": r2},
        "baseline": {"rmse": baseline["rmse"], "mae": baseline["mae"]},
        "features": [
            "jam",
            "hari",
            "kelembapan",
            "cahaya",
            "kelembapan_tanah",
            "lokasi (one-hot)",
        ],
    }
    OUTPUT.mkdir(parents=True, exist_ok=True)
    (OUTPUT / "ml.json").write_text(
        json.dumps(metrics, indent=2, default=str), encoding="utf-8"
    )
    print(f"Metrik ML disimpan: {OUTPUT / 'ml.json'}")
    spark.stop()


if __name__ == "__main__":
    main()
