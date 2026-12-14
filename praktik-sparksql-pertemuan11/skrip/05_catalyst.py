"""
Kegiatan 5 - Catalyst: melihat Spark menyusun ulang kueri kita.

    python3 skrip/05_catalyst.py

Inilah yang tidak dapat dilakukan Spark pada RDD. Karena DataFrame punya
skema dan operasinya dikenali, Spark boleh mengubah urutan pekerjaan
asalkan hasilnya tetap sama.
"""
from pyspark.sql import functions as F

from bantu import CSV_SENSOR, SKEMA_SENSOR, buat_spark, judul

spark = buat_spark("P11-Catalyst")

df = spark.read.csv(CSV_SENSOR, header=True, schema=SKEMA_SENSOR)
df.createOrReplaceTempView("sensor")

# ===============================================================
judul("a. Kueri yang sengaja ditulis dengan urutan buruk")
# ===============================================================
# Seluruh kolom diambil dulu, penyaringan ditaruh paling belakang.
# Ditulis seperti ini, manusia akan membaca: baca 7 kolom x 172.800
# baris, baru saring. Lihat apa yang dilakukan Catalyst terhadapnya.
kueri = spark.sql("""
    SELECT lokasi, suhu
    FROM (SELECT * FROM sensor) AS semua
    WHERE lokasi = 'GH-A' AND suhu > 30
""")

print("  SELECT lokasi, suhu")
print("  FROM (SELECT * FROM sensor) AS semua")
print("  WHERE lokasi = 'GH-A' AND suhu > 30")

# ===============================================================
judul("b. Empat tahap rencana")
# ===============================================================
qe = kueri._jdf.queryExecution()


def cetak(nama, rencana, batas=8):
    print(f"\n  == {nama} ==")
    for baris in str(rencana).strip().splitlines()[:batas]:
        print("  " + baris)


cetak("1. Parsed Logical Plan (hasil pembacaan teks kueri)", qe.logical())
cetak("2. Analyzed Logical Plan (nama kolom dicocokkan ke sumbernya)", qe.analyzed())
cetak("3. Optimized Logical Plan (aturan Catalyst diterapkan)", qe.optimizedPlan())
cetak("4. Physical Plan (cara menjalankannya sungguhan)", qe.executedPlan(), 10)

# ===============================================================
judul("c. Apa yang berubah")
# ===============================================================
print("  Pada rencana teroptimasi (tahap 3):")
print("    Sarang SubqueryAlias dan Project bertingkat hilang. Menulis")
print("    SELECT * di dalam kurung tidak meninggalkan jejak apa pun,")
print("    jadi tidak membuat kueri lebih lambat.")
print()
print("  Pada rencana fisik (tahap 4), perhatikan baris FileScan:")
print("    ReadSchema hanya menyebut lokasi dan suhu, bukan ketujuh")
print("    kolom. Ini disebut column pruning.")
print()
print("    PushedFilters memuat syarat lokasi dan suhu, artinya")
print("    penyaringan diturunkan sampai ke pembaca berkas. Ini disebut")
print("    predicate pushdown.")
print()
print("  Perhatikan bahwa baris Relation pada tahap 3 masih menyebut")
print("  ketujuh kolom. Pemangkasan kolom baru terlihat di tahap 4,")
print("  karena itu keputusan tentang CARA membaca, bukan tentang")
print("  bentuk logis kueri.")
print()
print("  Ketiganya terjadi tanpa kita minta. Kueri yang ditulis rapi dan")
print("  kueri yang ditulis berbelit menghasilkan rencana yang sama.")

# ===============================================================
judul("d. Yang TIDAK dapat diperbaiki Catalyst")
# ===============================================================
# Catalyst mengubah urutan pekerjaan, bukan isi pertanyaan. Dua kueri
# di bawah ini menjawab hal yang sama, tetapi yang kedua meminta
# pengurutan seluruh data padahal hanya butuh lima baris teratas.
print("  Kueri A: ambil 5 suhu tertinggi di GH-A")
a = spark.sql("SELECT suhu FROM sensor WHERE lokasi='GH-A' ORDER BY suhu DESC LIMIT 5")
print("  " + "\n  ".join(str(a._jdf.queryExecution().executedPlan()).strip().splitlines()[:4]))

print()
print("  Kueri B: urutkan SEMUA baris dulu, baru ambil lima di sisi Python")
b = spark.sql("SELECT suhu FROM sensor WHERE lokasi='GH-A' ORDER BY suhu DESC")
print("  " + "\n  ".join(str(b._jdf.queryExecution().executedPlan()).strip().splitlines()[:4]))
print()
print("  Pada kueri A, Spark tahu hanya 5 baris yang dibutuhkan, sehingga")
print("  dipakai TakeOrderedAndProject: tiap partisi cukup menyimpan 5")
print("  teratasnya sendiri. Pada kueri B, seluruh 34 ribu baris harus")
print("  benar-benar diurutkan.")
print()
print("  Catatan penting: LIMIT dan take(5) BUKAN hal yang sama dengan")
print("  collect() lalu dipotong di Python. Yang kedua menarik seluruh")
print("  data ke driver lebih dulu.")

# ===============================================================
judul("e. Membaca explain() dalam bentuk yang lebih mudah")
# ===============================================================
print("  explain('formatted') memisahkan pohon rencana dari rinciannya:")
print()
(df.filter("lokasi = 'GH-A'")
   .groupBy("lokasi").agg(F.avg("suhu"))
   .explain("formatted"))

print()
print("  Angka dalam kurung, misalnya (1), (2), menghubungkan tiap simpul")
print("  pohon di bagian atas dengan rinciannya di bagian bawah.")
print()

spark.stop()
