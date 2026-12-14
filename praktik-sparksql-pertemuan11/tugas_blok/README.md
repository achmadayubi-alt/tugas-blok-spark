# Tugas Blok Pertemuan 11-13

Nama: Achmad Ayubi Fario
NIM: 124203011

## Data

Data sensor greenhouse sintetis dibuat dengan seed NIM `124203011`.
Satu sumber data dipakai untuk bagian A sampai E.

```bash
python buat_sensor_csv.py --sensor 20 --hari 1 --seed 124203011 --output data/sensor.csv
```

## Menjalankan

Jalankan dari folder `praktik-sparksql-pertemuan11`:

```bash
python tugas_blok/01_batch_ab.py
python tugas_blok/02_streaming.py
python tugas_blok/03_ml.py
python tugas_blok/04_insights.py
python tugas_blok/buat_laporan.py
python tugas_blok/buat_docs.py
```

Keluaran berada di `output_tugas_blok/`.

## Isi

- `01_batch_ab.py`: bagian A dan B.
- `02_streaming.py`: bagian C.
- `03_ml.py`: bagian D.
- `04_insights.py`: bagian E.
- `buat_laporan.py`: PDF 10 halaman dengan tangkapan layar.
- `buat_docs.py`: versi Word `.docx` dengan tangkapan layar.
- `buat_laporan_gambar.py`: generator bersama PDF/DOCX.
- `01_skema_null_size.png` sampai `06_insights.png`: bukti eksekusi.
