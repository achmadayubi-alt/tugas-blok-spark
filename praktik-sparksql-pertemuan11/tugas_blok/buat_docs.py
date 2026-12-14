"""Membuat versi Word (.docx) dari laporan tugas blok."""

import json

from docx import Document
from docx.enum.table import WD_CELL_VERTICAL_ALIGNMENT, WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Pt, RGBColor

from common import IDENTITY, NIM, OUTPUT


DOCX = OUTPUT / "P11-13_124203011_Achmad_Ayubi_Fario.docx"
BLUE = RGBColor(24, 59, 86)
WHITE = RGBColor(255, 255, 255)


def setup_document() -> Document:
    document = Document()
    section = document.sections[0]
    section.page_width = Cm(21)
    section.page_height = Cm(29.7)
    section.top_margin = Cm(1.5)
    section.bottom_margin = Cm(1.5)
    section.left_margin = Cm(1.8)
    section.right_margin = Cm(1.8)

    styles = document.styles
    styles["Normal"].font.name = "Arial"
    styles["Normal"].font.size = Pt(10.5)
    styles["Title"].font.name = "Arial"
    styles["Title"].font.size = Pt(22)
    styles["Title"].font.bold = True
    styles["Title"].font.color.rgb = BLUE
    styles["Heading 1"].font.name = "Arial"
    styles["Heading 1"].font.size = Pt(16)
    styles["Heading 1"].font.bold = True
    styles["Heading 1"].font.color.rgb = BLUE
    styles["Heading 2"].font.name = "Arial"
    styles["Heading 2"].font.size = Pt(13)
    styles["Heading 2"].font.bold = True
    styles["Heading 2"].font.color.rgb = BLUE

    document.core_properties.title = "Tugas Blok Pertemuan 11-13"
    document.core_properties.author = f"{IDENTITY} ({NIM})"
    document.core_properties.subject = "Pemrosesan dan Analisis Data Skala Besar dengan Spark"
    document.core_properties.comments = "Versi Word yang dapat diedit dari laporan PDF."
    return document


def add_heading(document: Document, text: str) -> None:
    document.add_heading(text, level=1)


def add_paragraph(document: Document, text: str) -> None:
    paragraph = document.add_paragraph(text)
    paragraph.paragraph_format.space_after = Pt(6)
    paragraph.paragraph_format.line_spacing = 1.15


def add_table(document: Document, rows: list[list[str]], widths: list[float]) -> None:
    table = document.add_table(rows=0, cols=len(rows[0]))
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    table.style = "Table Grid"

    for row_index, row_values in enumerate(rows):
        row = table.add_row()
        for col_index, value in enumerate(row_values):
            cell = row.cells[col_index]
            cell.text = str(value)
            cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.CENTER
            cell.width = Cm(widths[col_index])
            for paragraph in cell.paragraphs:
                paragraph.paragraph_format.space_after = Pt(0)
                for run in paragraph.runs:
                    run.font.name = "Arial"
                    run.font.size = Pt(9)
            if row_index == 0:
                for paragraph in cell.paragraphs:
                    for run in paragraph.runs:
                        run.font.bold = True
                        run.font.color.rgb = WHITE
                cell._tc.get_or_add_tcPr().append(OxmlElement("w:shd"))
                shading = cell._tc.tcPr[-1]
                shading.set(qn("w:fill"), "183B56")
    document.add_paragraph()


def add_page_break(document: Document) -> None:
    document.add_page_break()


def main() -> None:
    batch = json.loads((OUTPUT / "batch_ab.json").read_text(encoding="utf-8"))
    ml = json.loads((OUTPUT / "ml.json").read_text(encoding="utf-8"))
    insights = json.loads((OUTPUT / "insights.json").read_text(encoding="utf-8"))

    document = setup_document()

    title = document.add_paragraph()
    title.alignment = WD_ALIGN_PARAGRAPH.CENTER
    title.paragraph_format.space_before = Pt(90)
    title_run = title.add_run("TUGAS BLOK PERTEMUAN 11-13")
    title_run.bold = True
    title_run.font.name = "Arial"
    title_run.font.size = Pt(22)
    title_run.font.color.rgb = BLUE

    subtitle = document.add_paragraph()
    subtitle.alignment = WD_ALIGN_PARAGRAPH.CENTER
    subtitle_run = subtitle.add_run(
        "Pemrosesan dan Analisis Data Skala Besar dengan Spark"
    )
    subtitle_run.bold = True
    subtitle_run.font.name = "Arial"
    subtitle_run.font.size = Pt(14)
    subtitle_run.font.color.rgb = BLUE

    document.add_paragraph()
    add_table(
        document,
        [
            ["Identitas", "Nilai"],
            ["Nama", IDENTITY],
            ["NIM", NIM],
            ["Program Studi", "Teknik Informatika"],
            ["Mata Kuliah", "Pengelolaan Data Berskala Besar (261030607)"],
            ["Dataset", "Sensor greenhouse sintetis, seed NIM"],
            ["Kode", "tugas_blok/"],
        ],
        [5, 9],
    )
    add_paragraph(
        document,
        "Laporan ini memuat bagian A sampai E. Seluruh angka berasal dari "
        "skrip yang tersedia di repositori dan dapat dijalankan ulang.",
    )
    add_page_break(document)

    add_heading(document, "1. Data dan Metode")
    add_paragraph(
        document,
        "Satu sumber data dipakai untuk seluruh bagian: data sensor greenhouse "
        "sintetis dari paket praktik. Data dibuat ulang dengan seed NIM "
        "124203011 agar berbeda dari teman. Terdapat 172.800 baris, 20 sensor, "
        "5 lokasi, dan rentang satu hari.",
    )
    add_paragraph(
        document,
        "Kolom waktu dibaca sebagai TimestampType karena dipakai untuk window "
        "dan pembagian waktu. id_sensor/lokasi adalah StringType. suhu, "
        "kelembapan, dan kelembapan_tanah adalah DoubleType karena dapat "
        "bernilai pecahan; cahaya adalah IntegerType karena generator "
        "menghasilkan bilangan bulat.",
    )
    add_table(
        document,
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
        [4, 3, 7],
    )
    add_page_break(document)

    add_heading(document, "2. Bagian A1 - Skema, Null, dan Parquet")
    add_paragraph(
        document,
        "Skema ditulis eksplisit dalam kode; inferSchema tidak dipakai pada "
        "jalur akhir. Tabel null berikut dihitung dari DataFrame yang dibaca "
        "dengan skema tersebut.",
    )
    null_rows = [["Kolom", "Jumlah null"]] + [
        [column, f"{count:,}"] for column, count in batch["null_counts"].items()
    ]
    add_table(document, null_rows, [8, 6])
    add_table(
        document,
        [
            ["Format", "Ukuran"],
            ["CSV", f"{batch['csv_bytes']:,} byte"],
            ["Parquet", f"{batch['parquet_bytes']:,} byte"],
            ["Rasio", f"{batch['csv_bytes'] / batch['parquet_bytes']:.2f}x"],
        ],
        [8, 6],
    )
    add_paragraph(
        document,
        "Parquet menyimpan tipe dan skema di dalam berkas. Penyimpanan kolom "
        "serta kompresi membuat ukuran lebih kecil dari CSV.",
    )
    add_page_break(document)

    add_heading(document, "3. Bagian A2 - Pertanyaan dan Hasil")
    add_paragraph(
        document,
        "Q1: lokasi mana paling panas dan paling tidak stabil? Hasil "
        "menunjukkan lokasi terpanas dan lokasi paling tidak stabil dapat "
        "dibahas terpisah; tidak otomatis sama.",
    )
    q1 = sorted(batch["q1"], key=lambda row: row["rerata_suhu"], reverse=True)
    q1_rows = [["Lokasi", "Rata-rata", "Simpangan", "Jumlah"]]
    q1_rows += [
        [
            row["lokasi"],
            f"{row['rerata_suhu']:.2f}",
            f"{row['simpangan_suhu']:.2f}",
            f"{row['jumlah']:,}",
        ]
        for row in q1
    ]
    add_table(document, q1_rows, [4, 3.5, 3.5, 3])
    add_paragraph(
        document,
        "Q2 memakai groupBy dua kunci (lokasi, jam) untuk melihat pola pada "
        "jam 00, 06, 12, dan 18. Q3 memakai window per lokasi untuk memilih "
        "tiga jam terpanas.",
    )
    add_paragraph(
        document,
        f"Pertanyaan Q1 ditulis ulang sebagai SQL. Hasil API dan SQL identik: "
        f"{batch['api_sql_identical']}.",
    )
    add_paragraph(
        document,
        "Pembahasan: angka rata-rata saja tidak cukup untuk menilai "
        "stabilitas. Simpangan digunakan untuk membedakan lokasi yang panas "
        "tetapi konsisten dari lokasi yang berfluktuasi.",
    )
    add_page_break(document)

    add_heading(document, "4. Bagian B - Rencana Eksekusi")
    add_paragraph(
        document,
        "Kueri yang sama dijalankan atas CSV dan Parquet. explain(True) "
        "menampilkan rencana fisik. Pada FileScan, PushedFilters memuat "
        "suhu > 33 dan ReadSchema memuat hanya kolom yang diperlukan.",
    )
    add_table(
        document,
        [
            ["Format", "Input yang dibaca"],
            ["CSV", f"{batch['csv_input_bytes']:,} byte"],
            ["Parquet", f"{batch['parquet_input_bytes']:,} byte"],
        ],
        [6, 8],
    )
    add_paragraph(
        document,
        "Parquet membaca lebih sedikit karena penyimpanan kolom dan statistik "
        "blok memungkinkan bagian yang tidak memenuhi syarat dilewati.",
    )
    add_paragraph(
        document,
        f"Untuk kueri filter lalu groupBy, Spark mencatat "
        f"{batch['stage_count']} stage baru. Stage terbentuk karena groupBy "
        "memerlukan shuffle Exchange menurut lokasi; scan dan agregasi "
        "dijalankan sebagai stage terpisah.",
    )
    add_paragraph(
        document,
        "Perhatian: column pruning tidak terlihat pada optimized logical "
        "plan; baris Relation masih menyebut seluruh kolom. Bukti yang "
        "dipakai adalah FileScan pada physical plan.",
    )
    add_page_break(document)

    add_heading(document, "5. Bagian C - Structured Streaming")
    add_paragraph(
        document,
        "Satu analisis bagian A dijalankan ulang sebagai streaming. Data "
        "sensor dikirim bertahap ke folder input sebagai berkas CSV. "
        "Agregasi memakai window 10 menit dan watermark 5 menit.",
    )
    add_paragraph(
        document,
        "Watermark memberi batas keterlambatan: event yang datang setelah "
        "batas watermark tidak lagi mengubah agregasi yang sudah ditutup. "
        "Event terlambat yang masih berada dalam batas dapat memperbarui "
        "jendela; event melewati batas akan dibuang oleh Spark.",
    )
    add_paragraph(
        document,
        "Bukti output beberapa batch disimpan di output_tugas_blok/"
        "streaming_evidence.txt. Batch menunjukkan rerata dan jumlah "
        "berubah seiring berkas baru masuk.",
    )
    add_paragraph(
        document,
        "Perbandingan batch vs stream: pertanyaan yang sama adalah rerata "
        "suhu per lokasi dan jendela waktu. Batch menghasilkan hasil akhir "
        "penuh; stream menghasilkan update bertahap dan mematuhi watermark.",
    )
    add_page_break(document)

    add_heading(document, "6. Bagian D - MLlib")
    add_paragraph(
        document,
        "Model LinearRegression memprediksi suhu. Fitur: jam, hari, "
        "kelembapan, cahaya, kelembapan_tanah, dan lokasi (one-hot). "
        "Target adalah suhu pada baris yang sama.",
    )
    add_paragraph(
        document,
        "Tidak ada kebocoran data: pembagian dilakukan menurut waktu, bukan "
        "acak. Pelatihan memakai periode lebih awal, pengujian periode "
        "sesudahnya. Lokasi di-index dan di-encode hanya di pipeline training.",
    )
    add_table(
        document,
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
        [5, 3, 3, 3],
    )
    add_paragraph(
        document,
        f"Jumlah latih: {ml['train_rows']:,}; jumlah uji: {ml['test_rows']:,}. "
        "Baseline adalah rata-rata suhu pada periode latihan.",
    )
    add_page_break(document)

    add_heading(document, "7. Bagian E - Informasi yang Dihasilkan")
    finding_rows = [["Temuan", "Angka"]]
    finding_rows += [[item["temuan"], item["angka"]] for item in insights["findings"]]
    add_table(document, finding_rows, [5, 9])
    action_rows = [["Saran", "Ukuran keberhasilan"]]
    action_rows += [[item["saran"], item["ukur"]] for item in insights["actions"]]
    add_table(document, action_rows, [7, 7])
    add_paragraph(
        document,
        "Batas kesimpulan: data sintetis satu hari, lima lokasi, dan 20 "
        "sensor. Tidak dapat menyimpulkan sebab fisik, kerusakan perangkat, "
        "atau efektivitas operasional greenhouse nyata.",
    )
    add_paragraph(
        document,
        "Perbandingan pengalaman: RDD pada Pertemuan 10 memerlukan 6 operasi "
        "utama, sedangkan DataFrame memerlukan 3. Spark SQL menghasilkan "
        "rencana yang sama dengan API. Artefak MapReduce/Hive Pertemuan 5/6 "
        "tidak tersedia di workspace, sehingga angka waktu tidak dapat "
        "diverifikasi dan dilaporkan apa adanya.",
    )
    add_page_break(document)

    add_heading(document, "8. Reproduksi dan Transparansi")
    add_paragraph(
        document,
        "Kode: tugas_blok/01_batch_ab.py, 02_streaming.py, 03_ml.py, "
        "04_insights.py, buat_laporan.py, dan buat_docs.py. Jalankan dari "
        "folder praktik-sparksql-pertemuan11.",
    )
    add_paragraph(
        document,
        "Bantuan AI: AI digunakan untuk menyusun struktur skrip, membuat "
        "laporan, dan memeriksa kesalahan sintaks. Hasil diverifikasi dengan "
        "menjalankan skrip, memeriksa output JSON, dan menguji bahwa API/SQL "
        "menghasilkan baris yang sama.",
    )
    add_paragraph(
        document,
        "Nama berkas Word: P11-13_124203011_Achmad_Ayubi_Fario.docx. "
        "Versi ini dapat diedit dan dipakai sebagai sumber untuk penyesuaian "
        "format sebelum pengumpulan.",
    )
    add_paragraph(
        document,
        "Catatan: bagian yang gagal dijalankan tetap dilaporkan. Semua "
        "angka dalam laporan dibuat dari output tugas; angka yang tidak "
        "dapat diverifikasi ditandai sebagai tidak tersedia.",
    )

    DOCX.parent.mkdir(parents=True, exist_ok=True)
    document.save(DOCX)
    print(f"DOCX dibuat: {DOCX}")


if __name__ == "__main__":
    main()
