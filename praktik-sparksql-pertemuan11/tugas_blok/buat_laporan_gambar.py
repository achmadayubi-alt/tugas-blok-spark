"""Membuat PDF dan DOCX dengan tangkapan layar hasil eksekusi."""

import json
from pathlib import Path

from docx import Document
from docx.enum.table import WD_CELL_VERTICAL_ALIGNMENT, WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.shared import Cm, Pt, RGBColor
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import cm
from reportlab.platypus import Image, PageBreak, Paragraph, SimpleDocTemplate, Spacer

from common import IDENTITY, NIM, OUTPUT


SCREENSHOT_DIR = Path(__file__).resolve().parent
PDF = OUTPUT / "P11-13_124203011_Achmad_Ayubi_Fario.pdf"
DOCX = OUTPUT / "P11-13_124203011_Achmad_Ayubi_Fario.docx"
BLUE = RGBColor(24, 59, 86)


def _load_metrics():
    batch = json.loads((OUTPUT / "batch_ab.json").read_text(encoding="utf-8"))
    ml = json.loads((OUTPUT / "ml.json").read_text(encoding="utf-8"))
    insights = json.loads((OUTPUT / "insights.json").read_text(encoding="utf-8"))
    return batch, ml, insights


def _pdf_styles():
    styles = getSampleStyleSheet()
    title = ParagraphStyle(
        "TitleCustom", parent=styles["Title"], alignment=TA_CENTER, leading=24
    )
    subtitle = ParagraphStyle(
        "SubtitleCustom", parent=styles["Heading2"], alignment=TA_CENTER
    )
    return styles, title, subtitle


def _pdf_image(name: str):
    image = Image(str(SCREENSHOT_DIR / name))
    image.drawWidth = 16 * cm
    image.drawHeight = 9 * cm
    image.hAlign = "CENTER"
    return image


def buat_pdf() -> None:
    batch, ml, insights = _load_metrics()
    styles, title_style, subtitle_style = _pdf_styles()
    PDF.parent.mkdir(parents=True, exist_ok=True)

    document = SimpleDocTemplate(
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
        Paragraph("TUGAS BLOK PERTEMUAN 11-13", title_style),
        Spacer(1, 0.4 * cm),
        Paragraph("Pemrosesan dan Analisis Data Skala Besar dengan Spark", subtitle_style),
        Spacer(1, 2 * cm),
        Paragraph(f"<b>Nama:</b> {IDENTITY}", styles["BodyText"]),
        Paragraph(f"<b>NIM:</b> {NIM}", styles["BodyText"]),
        Paragraph("<b>Program Studi:</b> Teknik Informatika", styles["BodyText"]),
        Paragraph(
            "<b>Mata Kuliah:</b> Pengelolaan Data Berskala Besar (261030607)",
            styles["BodyText"],
        ),
        Spacer(1, 1 * cm),
        Paragraph(
            "Laporan ini memuat bagian A sampai E. Semua angka dan tangkapan layar "
            "berasal dari eksekusi skrip yang dapat dijalankan ulang.",
            styles["BodyText"],
        ),
        PageBreak(),
    ]

    story += [
        Paragraph("1. Data dan Metode - Bagian A1", styles["Heading1"]),
        Paragraph(
            "Satu sumber data dipakai untuk seluruh bagian: sensor greenhouse "
            "sintetis dengan seed NIM 124203011. Data berisi 172.800 baris, "
            "20 sensor, 5 lokasi, dan rentang satu hari.",
            styles["BodyText"],
        ),
        Paragraph(
            "Skema ditulis eksplisit. waktu bertipe TimestampType; id_sensor "
            "dan lokasi bertipe StringType; suhu, kelembapan, dan "
            "kelembapan_tanah bertipe DoubleType; cahaya bertipe IntegerType.",
            styles["BodyText"],
        ),
        _pdf_image("01_skema_null_size.png"),
        Paragraph(
            "Screenshot memperlihatkan printSchema, jumlah null tiap kolom, "
            "dan ukuran CSV/Parquet.",
            styles["BodyText"],
        ),
        PageBreak(),
    ]

    story += [
        Paragraph("2. Bagian A2 - Q1", styles["Heading1"]),
        Paragraph(
            "Q1 menjawab lokasi mana paling panas dan paling tidak stabil. "
            "Rata-rata dan simpangan ditampilkan sebagai dua ukuran terpisah.",
            styles["BodyText"],
        ),
        _pdf_image("02_q1_sql.png"),
        Paragraph(
            f"Q1 API dan SQL menghasilkan hasil yang identik: "
            f"{batch['api_sql_identical']}.",
            styles["BodyText"],
        ),
        PageBreak(),
    ]

    story += [
        Paragraph("3. Bagian A2 - Q2", styles["Heading1"]),
        Paragraph(
            "Q2 memakai groupBy dua kunci, lokasi dan jam, untuk melihat "
            "pola suhu pada jam 00, 06, 12, dan 18.",
            styles["BodyText"],
        ),
        _pdf_image("02_q2_sql.png"),
        PageBreak(),
    ]

    story += [
        Paragraph("4. Bagian A2 - Q3", styles["Heading1"]),
        Paragraph(
            "Q3 memakai window per lokasi untuk memilih tiga jam terpanas "
            "pada masing-masing lokasi.",
            styles["BodyText"],
        ),
        _pdf_image("02_q3_sql.png"),
        PageBreak(),
    ]

    story += [
        Paragraph("5. Bagian B - Rencana Eksekusi", styles["Heading1"]),
        Paragraph(
            "Screenshot memperlihatkan input CSV/Parquet, physical plan, "
            "PushedFilters, ReadSchema, dan stage yang terbentuk.",
            styles["BodyText"],
        ),
        _pdf_image("03_explain_bytes_stage.png"),
        Paragraph(
            f"Input CSV: {batch['csv_input_bytes']:,} byte; input Parquet: "
            f"{batch['parquet_input_bytes']:,} byte.",
            styles["BodyText"],
        ),
        PageBreak(),
    ]

    story += [
        Paragraph("6. Bagian C - Structured Streaming", styles["Heading1"]),
        Paragraph(
            "Satu analisis batch dijalankan ulang sebagai streaming dengan "
            "window 10 menit dan watermark 5 menit. Screenshot menggabungkan "
            "tiga batch berturut-turut.",
            styles["BodyText"],
        ),
        _pdf_image("04_stream_batch.png"),
        Paragraph(
            "Angka rerata dan jumlah berubah ketika batch baru diproses.",
            styles["BodyText"],
        ),
        PageBreak(),
    ]

    story += [
        Paragraph("7. Bagian D - MLlib", styles["Heading1"]),
        Paragraph(
            "LinearRegression memprediksi suhu menggunakan jam, hari, "
            "kelembapan, cahaya, kelembapan_tanah, dan lokasi one-hot.",
            styles["BodyText"],
        ),
        _pdf_image("05_ml.png"),
        Paragraph(
            f"Model RMSE {ml['model']['rmse']:.3f} dibanding baseline "
            f"{ml['baseline']['rmse']:.3f}. Pembagian dilakukan kronologis.",
            styles["BodyText"],
        ),
        PageBreak(),
    ]

    story += [
        Paragraph("8. Bagian E - Informasi yang Dihasilkan", styles["Heading1"]),
        Paragraph(
            "Temuan, saran tindakan, dan ukuran keberhasilan ditunjukkan "
            "pada screenshot hasil eksekusi.",
            styles["BodyText"],
        ),
        _pdf_image("06_insights.png"),
        Paragraph(
            "Batas kesimpulan: data sintetis satu hari dan tidak dapat "
            "membuktikan sebab fisik atau efektivitas greenhouse nyata.",
            styles["BodyText"],
        ),
        PageBreak(),
    ]

    story += [
        Paragraph("9. Reproduksi dan Transparansi", styles["Heading1"]),
        Paragraph(
            "Jalankan skrip dari folder praktik-sparksql-pertemuan11:",
            styles["BodyText"],
        ),
        Paragraph(
            "python tugas_blok/01_batch_ab.py<br/>"
            "python tugas_blok/02_streaming.py<br/>"
            "python tugas_blok/03_ml.py<br/>"
            "python tugas_blok/04_insights.py<br/>"
            "python tugas_blok/buat_laporan.py<br/>"
            "python tugas_blok/buat_docs.py",
            styles["Code"],
        ),
        Paragraph(
            "Bantuan AI digunakan untuk menyusun skrip dan laporan. Hasil "
            "diverifikasi melalui eksekusi, pemeriksaan output JSON, dan "
            "pemeriksaan tampilan tangkapan layar.",
            styles["BodyText"],
        ),
        Paragraph(
            "Repositori: https://github.com/achmadayubi-alt/tugas-blok-spark",
            styles["BodyText"],
        ),
    ]

    document.build(story)
    print(f"PDF dibuat: {PDF}")


def _docx_style(document: Document) -> None:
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


def _docx_page(document: Document, heading: str, paragraphs, image_name: str) -> None:
    document.add_heading(heading, level=1)
    for text in paragraphs:
        paragraph = document.add_paragraph(text)
        paragraph.paragraph_format.space_after = Pt(6)
        paragraph.paragraph_format.line_spacing = 1.15
    document.add_picture(str(SCREENSHOT_DIR / image_name), width=Cm(16))
    document.paragraphs[-1].alignment = WD_ALIGN_PARAGRAPH.CENTER


def buat_docx() -> None:
    batch, ml, insights = _load_metrics()
    document = Document()
    _docx_style(document)
    document.core_properties.title = "Tugas Blok Pertemuan 11-13"
    document.core_properties.author = f"{IDENTITY} ({NIM})"

    title = document.add_paragraph()
    title.alignment = WD_ALIGN_PARAGRAPH.CENTER
    title.paragraph_format.space_before = Pt(90)
    run = title.add_run("TUGAS BLOK PERTEMUAN 11-13")
    run.bold = True
    run.font.name = "Arial"
    run.font.size = Pt(22)
    run.font.color.rgb = BLUE
    subtitle = document.add_paragraph()
    subtitle.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = subtitle.add_run("Pemrosesan dan Analisis Data Skala Besar dengan Spark")
    run.bold = True
    run.font.name = "Arial"
    run.font.size = Pt(14)
    run.font.color.rgb = BLUE
    document.add_paragraph()
    document.add_paragraph(f"Nama: {IDENTITY}")
    document.add_paragraph(f"NIM: {NIM}")
    document.add_paragraph("Program Studi: Teknik Informatika")
    document.add_paragraph("Mata Kuliah: Pengelolaan Data Berskala Besar (261030607)")
    document.add_paragraph(
        "Laporan ini memuat bagian A sampai E. Semua angka dan tangkapan layar "
        "berasal dari eksekusi skrip yang dapat dijalankan ulang."
    )
    document.add_page_break()

    _docx_page(
        document,
        "1. Data dan Metode - Bagian A1",
        [
            "Satu sumber data dipakai untuk seluruh bagian: sensor greenhouse "
            "sintetis dengan seed NIM 124203011. Data berisi 172.800 baris, "
            "20 sensor, 5 lokasi, dan rentang satu hari.",
            "Skema ditulis eksplisit. waktu bertipe TimestampType; id_sensor "
            "dan lokasi bertipe StringType; suhu, kelembapan, dan "
            "kelembapan_tanah bertipe DoubleType; cahaya bertipe IntegerType.",
        ],
        "01_skema_null_size.png",
    )
    document.add_page_break()

    _docx_page(
        document,
        "2. Bagian A2 - Q1",
        [
            "Q1 menjawab lokasi mana paling panas dan paling tidak stabil. "
            "Rata-rata dan simpangan ditampilkan sebagai dua ukuran terpisah.",
            f"Q1 API dan SQL menghasilkan hasil yang identik: "
            f"{batch['api_sql_identical']}.",
        ],
        "02_q1_sql.png",
    )
    document.add_page_break()

    _docx_page(
        document,
        "3. Bagian A2 - Q2",
        [
            "Q2 memakai groupBy dua kunci, lokasi dan jam, untuk melihat "
            "pola suhu pada jam 00, 06, 12, dan 18."
        ],
        "02_q2_sql.png",
    )
    document.add_page_break()

    _docx_page(
        document,
        "4. Bagian A2 - Q3",
        [
            "Q3 memakai window per lokasi untuk memilih tiga jam terpanas "
            "pada masing-masing lokasi."
        ],
        "02_q3_sql.png",
    )
    document.add_page_break()

    _docx_page(
        document,
        "5. Bagian B - Rencana Eksekusi",
        [
            "Screenshot memperlihatkan input CSV/Parquet, physical plan, "
            "PushedFilters, ReadSchema, dan stage yang terbentuk.",
            f"Input CSV: {batch['csv_input_bytes']:,} byte; input Parquet: "
            f"{batch['parquet_input_bytes']:,} byte.",
        ],
        "03_explain_bytes_stage.png",
    )
    document.add_page_break()

    _docx_page(
        document,
        "6. Bagian C - Structured Streaming",
        [
            "Satu analisis batch dijalankan ulang sebagai streaming dengan "
            "window 10 menit dan watermark 5 menit. Screenshot menggabungkan "
            "tiga batch berturut-turut.",
            "Angka rerata dan jumlah berubah ketika batch baru diproses.",
        ],
        "04_stream_batch.png",
    )
    document.add_page_break()

    _docx_page(
        document,
        "7. Bagian D - MLlib",
        [
            "LinearRegression memprediksi suhu menggunakan jam, hari, "
            "kelembapan, cahaya, kelembapan_tanah, dan lokasi one-hot.",
            f"Model RMSE {ml['model']['rmse']:.3f} dibanding baseline "
            f"{ml['baseline']['rmse']:.3f}. Pembagian dilakukan kronologis.",
        ],
        "05_ml.png",
    )
    document.add_page_break()

    _docx_page(
        document,
        "8. Bagian E - Informasi yang Dihasilkan",
        [
            "Temuan, saran tindakan, dan ukuran keberhasilan ditunjukkan "
            "pada screenshot hasil eksekusi.",
            "Batas kesimpulan: data sintetis satu hari dan tidak dapat "
            "membuktikan sebab fisik atau efektivitas greenhouse nyata.",
        ],
        "06_insights.png",
    )
    document.add_page_break()

    document.add_heading("9. Reproduksi dan Transparansi", level=1)
    document.add_paragraph(
        "Jalankan skrip dari folder praktik-sparksql-pertemuan11:"
    )
    document.add_paragraph(
        "python tugas_blok/01_batch_ab.py\n"
        "python tugas_blok/02_streaming.py\n"
        "python tugas_blok/03_ml.py\n"
        "python tugas_blok/04_insights.py\n"
        "python tugas_blok/buat_laporan.py\n"
        "python tugas_blok/buat_docs.py"
    )
    document.add_paragraph(
        "Bantuan AI digunakan untuk menyusun skrip dan laporan. Hasil "
        "diverifikasi melalui eksekusi, pemeriksaan output JSON, dan "
        "pemeriksaan tampilan tangkapan layar."
    )
    document.add_paragraph(
        "Repositori: https://github.com/achmadayubi-alt/tugas-blok-spark"
    )

    DOCX.parent.mkdir(parents=True, exist_ok=True)
    document.save(DOCX)
    print(f"DOCX dibuat: {DOCX}")


if __name__ == "__main__":
    buat_pdf()
    buat_docx()
