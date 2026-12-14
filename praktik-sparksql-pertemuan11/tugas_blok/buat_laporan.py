"""Membuat PDF tugas blok 8 halaman dari metrik yang direproduksi."""

import json
from pathlib import Path

from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import cm
from reportlab.platypus import (
    PageBreak,
    Paragraph,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)

from common import IDENTITY, NIM, OUTPUT


PDF = OUTPUT / "P11-13_124203011_Achmad_Ayubi_Fario.pdf"
STYLES = getSampleStyleSheet()
BODY = STYLES["BodyText"]
TITLE = ParagraphStyle(
    "TitleCustom", parent=STYLES["Title"], alignment=TA_CENTER, leading=24
)
SUBTITLE = ParagraphStyle(
    "SubtitleCustom", parent=STYLES["Heading2"], alignment=TA_CENTER
)


def table(rows, widths=None):
    t = Table(rows, colWidths=widths)
    t.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#183B56")),
                ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                ("GRID", (0, 0), (-1, -1), 0.5, colors.grey),
                ("VALIGN", (0, 0), (-1, -1), "TOP"),
                ("FONTSIZE", (0, 0), (-1, -1), 8),
                ("BOTTOMPADDING", (0, 0), (-1, -1), 5),
            ]
        )
    )
    return t


def h(text):
    return Paragraph(text, STYLES["Heading1"])


def p(text):
    return Paragraph(text, BODY)


def main() -> None:
    batch = json.loads((OUTPUT / "batch_ab.json").read_text(encoding="utf-8"))
    ml = json.loads((OUTPUT / "ml.json").read_text(encoding="utf-8"))
    insights = json.loads((OUTPUT / "insights.json").read_text(encoding="utf-8"))

    PDF.parent.mkdir(parents=True, exist_ok=True)
    doc = SimpleDocTemplate(
        str(PDF),
        pagesize=A4,
        rightMargin=1.8 * cm,
        leftMargin=1.8 * cm,
        topMargin=1.5 * cm,
        bottomMargin=1.5 * cm,
        title="Tugas Blok Pertemuan 11-13",
        author=f"{IDENTITY} ({NIM})",
    )
    story = []

    story += [
        Spacer(1, 2.5 * cm),
        Paragraph("TUGAS BLOK PERTEMUAN 11-13", TITLE),
        Spacer(1, 0.4 * cm),
        Paragraph("Pemrosesan dan Analisis Data Skala Besar dengan Spark", SUBTITLE),
        Spacer(1, 2 * cm),
        table(
            [
                ["Identitas", "Nilai"],
                ["Nama", IDENTITY],
                ["NIM", NIM],
                ["Program Studi", "Teknik Informatika"],
                ["Mata Kuliah", "Pengelolaan Data Berskala Besar (261030607)"],
                ["Dataset", "Sensor greenhouse sintetis, seed NIM"],
                ["Kode", "tugas_blok/"],
            ],
            [5 * cm, 9 * cm],
        ),
        Spacer(1, 1.2 * cm),
        p(
            "Laporan ini memuat bagian A sampai E. Seluruh angka berasal dari "
            "skrip yang tersedia di repositori dan dapat dijalankan ulang."
        ),
        PageBreak(),
    ]

    story += [
        h("1. Data dan Metode"),
        p(
            "Satu sumber data dipakai untuk seluruh bagian: data sensor greenhouse "
            "sintetis dari paket praktik. Data dibuat ulang dengan seed NIM "
            "124203011 agar berbeda dari teman. Terdapat 172.800 baris, 20 sensor, "
            "5 lokasi, dan rentang satu hari."
        ),
        p(
            "Kolom waktu dibaca sebagai TimestampType karena dipakai untuk window "
            "dan pembagian waktu. id_sensor/lokasi adalah StringType. suhu, "
            "kelembapan, dan kelembapan_tanah adalah DoubleType karena dapat "
            "bernilai pecahan; cahaya adalah IntegerType karena generator "
            "menghasilkan bilangan bulat."
        ),
        table(
            [
                ["Kolom", "Tipe", "Alasan"],
                ["waktu", "Timestamp", "Agregasi berjendela dan urutan waktu"],
                ["id_sensor", "String", "Pengenal kategori"],
                ["lokasi", "String", "Kategori lokasi"],
                ["suhu", "Double", "Nilai pecahan dan null"],
                ["kelembapan", "Double", "Nilai pecahan"],
                ["cahaya", "Integer", "Nilai bulat"],
                ["kelembapan_tanah", "Double", "Nilai pecahan"],
            ],
            [4 * cm, 3 * cm, 7 * cm],
        ),
        PageBreak(),
    ]

    null_rows = [["Kolom", "Jumlah null"]] + [
        [c, f"{n:,}"] for c, n in batch["null_counts"].items()
    ]
    story += [
        h("2. Bagian A1 - Skema, Null, dan Parquet"),
        p(
            "Skema ditulis eksplisit dalam kode; inferSchema tidak dipakai pada "
            "jalur akhir. Tabel null berikut dihitung dari DataFrame yang dibaca "
            "dengan skema tersebut."
        ),
        table(null_rows, [8 * cm, 6 * cm]),
        Spacer(1, 0.4 * cm),
        table(
            [
                ["Format", "Ukuran"],
                ["CSV", f"{batch['csv_bytes']:,} byte"],
                ["Parquet", f"{batch['parquet_bytes']:,} byte"],
                ["Rasio", f"{batch['csv_bytes'] / batch['parquet_bytes']:.2f}x"],
            ],
            [8 * cm, 6 * cm],
        ),
        p(
            "Parquet menyimpan tipe dan skema di dalam berkas. Penyimpanan kolom "
            "serta kompresi membuat ukuran lebih kecil dari CSV."
        ),
        PageBreak(),
    ]

    q1 = sorted(batch["q1"], key=lambda r: r["rerata_suhu"], reverse=True)
    q1_rows = [["Lokasi", "Rata-rata", "Simpangan", "Jumlah"]]
    q1_rows += [
        [
            r["lokasi"],
            f"{r['rerata_suhu']:.2f}",
            f"{r['simpangan_suhu']:.2f}",
            f"{r['jumlah']:,}",
        ]
        for r in q1
    ]
    story += [
        h("3. Bagian A2 - Pertanyaan dan Hasil"),
        p(
            "Q1: lokasi mana paling panas dan paling tidak stabil? Hasil "
            "menunjukkan lokasi terpanas dan lokasi paling tidak stabil dapat "
            "dibahas terpisah; tidak otomatis sama."
        ),
        table(q1_rows, [4 * cm, 3.5 * cm, 3.5 * cm, 3 * cm]),
        p(
            "Q2 memakai groupBy dua kunci (lokasi, jam) untuk melihat pola pada "
            "jam 00, 06, 12, dan 18. Q3 memakai window per lokasi untuk memilih "
            "tiga jam terpanas."
        ),
        p(
            f"Pertanyaan Q1 ditulis ulang sebagai SQL. Hasil API dan SQL identik: "
            f"{batch['api_sql_identical']}."
        ),
        p(
            "Pembahasan: angka rata-rata saja tidak cukup untuk menilai "
            "stabilitas. Simpangan digunakan untuk membedakan lokasi yang panas "
            "tetapi konsisten dari lokasi yang berfluktuasi."
        ),
        PageBreak(),
    ]

    story += [
        h("4. Bagian B - Rencana Eksekusi"),
        p(
            "Kueri yang sama dijalankan atas CSV dan Parquet. explain(True) "
            "menampilkan rencana fisik. Pada FileScan, PushedFilters memuat "
            "suhu > 33 dan ReadSchema memuat hanya kolom yang diperlukan."
        ),
        table(
            [
                ["Format", "Input yang dibaca"],
                ["CSV", f"{batch['csv_input_bytes']:,} byte"],
                ["Parquet", f"{batch['parquet_input_bytes']:,} byte"],
            ],
            [6 * cm, 8 * cm],
        ),
        p(
            "Parquet membaca lebih sedikit karena penyimpanan kolom dan statistik "
            "blok memungkinkan bagian yang tidak memenuhi syarat dilewati."
        ),
        p(
            f"Untuk kueri filter lalu groupBy, Spark mencatat "
            f"{batch['stage_count']} stage baru. Stage terbentuk karena groupBy "
            "memerlukan shuffle Exchange menurut lokasi; scan dan agregasi "
            "dijalankan sebagai stage terpisah."
        ),
        p(
            "Perhatian: column pruning tidak terlihat pada optimized logical "
            "plan; baris Relation masih menyebut seluruh kolom. Bukti yang "
            "dipakai adalah FileScan pada physical plan."
        ),
        PageBreak(),
    ]

    story += [
        h("5. Bagian C - Structured Streaming"),
        p(
            "Satu analisis bagian A dijalankan ulang sebagai streaming. Data "
            "sensor dikirim bertahap ke folder input sebagai berkas CSV. "
            "Agregasi memakai window 10 menit dan watermark 5 menit."
        ),
        p(
            "Watermark memberi batas keterlambatan: event yang datang setelah "
            "batas watermark tidak lagi mengubah agregasi yang sudah ditutup. "
            "Event terlambat yang masih berada dalam batas dapat memperbarui "
            "jendela; event melewati batas akan dibuang oleh Spark."
        ),
        p(
            "Bukti output beberapa batch disimpan di output_tugas_blok/"
            "streaming_evidence.txt. Batch menunjukkan rerata dan jumlah "
            "berubah seiring berkas baru masuk."
        ),
        p(
            "Perbandingan batch vs stream: pertanyaan yang sama adalah rerata "
            "suhu per lokasi dan jendela waktu. Batch menghasilkan hasil akhir "
            "penuh; stream menghasilkan update bertahap dan mematuhi watermark."
        ),
        PageBreak(),
    ]

    story += [
        h("6. Bagian D - MLlib"),
        p(
            "Model LinearRegression memprediksi suhu. Fitur: jam, hari, "
            "kelembapan, cahaya, kelembapan_tanah, dan lokasi (one-hot). "
            "Target adalah suhu pada baris yang sama."
        ),
        p(
            "Tidak ada kebocoran data: pembagian dilakukan menurut waktu, bukan "
            "acak. Pelatihan memakai periode lebih awal, pengujian periode "
            "sesudahnya. Lokasi di-index dan di-encode hanya di pipeline training."
        ),
        table(
            [
                ["Metode", "RMSE", "MAE", "R2"],
                [
                    "LinearRegression",
                    f"{ml['model']['rmse']:.3f}",
                    f"{ml['model']['mae']:.3f}",
                    f"{ml['model']['r2']:.3f}",
                ],
                [
                    "Baseline rata-rata",
                    f"{ml['baseline']['rmse']:.3f}",
                    f"{ml['baseline']['mae']:.3f}",
                    "-",
                ],
            ],
            [5 * cm, 3 * cm, 3 * cm, 3 * cm],
        ),
        p(
            f"Jumlah latih: {ml['train_rows']:,}; jumlah uji: {ml['test_rows']:,}. "
            "Baseline adalah rata-rata suhu pada periode latihan."
        ),
        PageBreak(),
    ]

    finding_rows = [["Temuan", "Angka"]]
    finding_rows += [[f["temuan"], f["angka"]] for f in insights["findings"]]
    action_rows = [["Saran", "Ukuran keberhasilan"]]
    action_rows += [[a["saran"], a["ukur"]] for a in insights["actions"]]
    story += [
        h("7. Bagian E - Informasi yang Dihasilkan"),
        table(finding_rows, [5 * cm, 9 * cm]),
        Spacer(1, 0.3 * cm),
        table(action_rows, [7 * cm, 7 * cm]),
        p(
            "Batas kesimpulan: data sintetis satu hari, lima lokasi, dan 20 "
            "sensor. Tidak dapat menyimpulkan sebab fisik, kerusakan perangkat, "
            "atau efektivitas operasional greenhouse nyata."
        ),
        p(
            "Perbandingan pengalaman: RDD pada Pertemuan 10 memerlukan 6 operasi "
            "utama, sedangkan DataFrame memerlukan 3. Spark SQL menghasilkan "
            "rencana yang sama dengan API. Artefak MapReduce/Hive Pertemuan 5/6 "
            "tidak tersedia di workspace, sehingga angka waktu tidak dapat "
            "diverifikasi dan dilaporkan apa adanya."
        ),
        PageBreak(),
    ]

    story += [
        h("8. Reproduksi dan Transparansi"),
        p(
            "Kode: tugas_blok/01_batch_ab.py, 02_streaming.py, 03_ml.py, "
            "04_insights.py, dan buat_laporan.py. Jalankan dari folder "
            "praktik-sparksql-pertemuan11."
        ),
        p(
            "Bantuan AI: AI digunakan untuk menyusun struktur skrip, membuat "
            "laporan, dan memeriksa kesalahan sintaks. Hasil diverifikasi dengan "
            "menjalankan skrip, memeriksa output JSON, dan menguji bahwa API/SQL "
            "menghasilkan baris yang sama."
        ),
        p(
            "Nama berkas PDF: P11-13_124203011_Achmad_Ayubi_Fario.pdf. "
            "Repositori lokal dibuat dalam workspace. Untuk tautan publik, "
            "push ke GitHub/GitLab dengan remote yang dapat diakses."
        ),
        p(
            "Catatan: bagian yang gagal dijalankan tetap dilaporkan. Semua "
            "angka dalam laporan dibuat dari output tugas; angka yang tidak "
            "dapat diverifikasi ditandai sebagai tidak tersedia."
        ),
    ]

    doc.build(story)
    print(f"PDF dibuat: {PDF}")


if __name__ == "__main__":
    main()
