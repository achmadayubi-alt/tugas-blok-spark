"""Bagian E: temuan, saran, batas kesimpulan, dan perbandingan."""

import json
from pathlib import Path

from common import OUTPUT


def main() -> None:
    batch = json.loads((OUTPUT / "batch_ab.json").read_text(encoding="utf-8"))
    ml = json.loads((OUTPUT / "ml.json").read_text(encoding="utf-8"))
    q1 = sorted(batch["q1"], key=lambda r: r["rerata_suhu"], reverse=True)
    hottest = q1[0]
    least_stable = max(q1, key=lambda r: r["simpangan_suhu"])

    findings = [
        {
            "temuan": "Lokasi terpanas",
            "angka": f"{hottest['lokasi']} rerata {hottest['rerata_suhu']:.2f} C",
        },
        {
            "temuan": "Lokasi paling tidak stabil",
            "angka": f"{least_stable['lokasi']} simpangan {least_stable['simpangan_suhu']:.2f} C",
        },
        {
            "temuan": "Kompresi Parquet",
            "angka": f"{batch['csv_bytes'] / batch['parquet_bytes']:.2f}x lebih kecil",
        },
        {
            "temuan": "Byte dibaca",
            "angka": f"CSV {batch['csv_input_bytes']:,} vs Parquet {batch['parquet_input_bytes']:,}",
        },
        {
            "temuan": "Regresi vs baseline",
            "angka": f"RMSE model {ml['model']['rmse']:.3f} vs baseline {ml['baseline']['rmse']:.3f}",
        },
    ]

    actions = [
        {
            "saran": "Prioritaskan inspeksi lokasi paling tidak stabil.",
            "ukur": "simpangan suhu dan jumlah alarm per jam setelah intervensi",
        },
        {
            "saran": "Simpan data olahan sebagai Parquet dan baca hanya kolom diperlukan.",
            "ukur": "byte dibaca dan waktu kueri per 100 ribu baris",
        },
    ]

    report = {
        "findings": findings,
        "actions": actions,
        "boundaries": (
            "Data sintetis satu hari, lima lokasi, dan 20 sensor. "
            "Tidak dapat menyimpulkan sebab fisik, kerusakan perangkat, "
            "atau efektivitas operasional di greenhouse nyata."
        ),
        "comparison": {
            "RDD_vs_DataFrame": "Skrip Pertemuan 10 membandingkan 6 operasi RDD dan 3 operasi DataFrame.",
            "MapReduce_Hive": "Artefak pertemuan 5/6 tidak tersedia di workspace; angka waktu tidak dapat diverifikasi.",
            "Spark_SQL": f"API vs SQL identik: {batch['api_sql_identical']}",
        },
    }
    (OUTPUT / "insights.json").write_text(
        json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
