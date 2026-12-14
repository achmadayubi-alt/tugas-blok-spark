"""
Kegiatan 6 - Parquet: menyimpan data menurut kolom.

    python3 skrip/06_parquet.py

CSV menyimpan data baris demi baris. Parquet menyimpannya kolom demi
kolom. Perbedaan sederhana itu mengubah ukuran berkas dan kecepatan
kueri secara mencolok.
"""
import json
import shutil
import urllib.request

from pyspark.sql import functions as F

from bantu import (CSV_SENSOR, PARQUET_SENSOR, SKEMA_SENSOR, buat_spark,
                   judul, rapi, ukur, ukuran_byte)

spark = buat_spark("P11-Parquet")

df = spark.read.csv(CSV_SENSOR, header=True, schema=SKEMA_SENSOR)

# ===============================================================
judul("a. Menulis ulang data yang sama sebagai Parquet")
# ===============================================================
shutil.rmtree(PARQUET_SENSOR, ignore_errors=True)
df.write.mode("overwrite").parquet(PARQUET_SENSOR)

b_csv = ukuran_byte(CSV_SENSOR)
b_par = ukuran_byte(PARQUET_SENSOR)
print(f"  CSV     : {rapi(b_csv)}")
print(f"  Parquet : {rapi(b_par)}")
print(f"  Parquet {b_csv / b_par:.1f} kali lebih kecil, isinya sama persis.")
print()
print("  Sebabnya: dalam satu kolom, nilainya mirip-mirip. Kolom lokasi")
print("  hanya berisi lima nilai berbeda yang berulang, dan kolom waktu")
print("  naik teratur. Data semacam itu sangat mudah dimampatkan bila")
print("  disimpan berdekatan. Pada CSV, nilai-nilai itu terselang-seling")
print("  dengan kolom lain sehingga polanya hilang.")

# ===============================================================
judul("b. Skema ikut tersimpan di dalam berkas")
# ===============================================================
par = spark.read.parquet(PARQUET_SENSOR)
par.printSchema()
print("  Tidak ada header=True, tidak ada inferSchema, tidak ada skema")
print("  yang perlu dituliskan ulang. Parquet menyimpan tipe tiap kolom")
print("  di dalam berkasnya sendiri.")

# ===============================================================
judul("c. Membaca satu kolom dari tujuh")
# ===============================================================
# Pada CSV, membaca satu kolom tetap berarti membaca seluruh baris lalu
# membuang kolom lain. Pada Parquet, kolom lain tidak disentuh.
t_csv = ukur(lambda: spark.read.csv(CSV_SENSOR, header=True, schema=SKEMA_SENSOR)
             .agg(F.avg("suhu")).collect())
t_par = ukur(lambda: spark.read.parquet(PARQUET_SENSOR).agg(F.avg("suhu")).collect())

print(f"  rata-rata suhu dari CSV     : {t_csv:.2f} detik")
print(f"  rata-rata suhu dari Parquet : {t_par:.2f} detik")
if t_par > 0:
    print(f"  Parquet {t_csv / t_par:.1f} kali lebih cepat")

# ===============================================================
judul("d. Mengukur byte yang benar-benar dibaca dari disk")
# ===============================================================
# Waktu bergantung pada mesin, jadi yang diukur di sini jumlah byte yang
# dibaca, lewat penghitung bawaan Spark di REST API yang melayani Spark UI.
DASAR = spark.sparkContext.uiWebUrl
APP = json.load(urllib.request.urlopen(f"{DASAR}/api/v1/applications"))[0]["id"]


def byte_dibaca():
    stages = json.load(urllib.request.urlopen(f"{DASAR}/api/v1/applications/{APP}/stages"))
    return sum(s.get("inputBytes", 0) for s in stages)


awal = byte_dibaca()
(spark.read.csv(CSV_SENSOR, header=True, schema=SKEMA_SENSOR)
      .select("suhu").filter("suhu > 33").count())
baca_csv = byte_dibaca() - awal

awal = byte_dibaca()
spark.read.parquet(PARQUET_SENSOR).select("suhu").filter("suhu > 33").count()
baca_par = byte_dibaca() - awal

print("  Pertanyaan yang sama: berapa baris yang suhunya di atas 33?")
print()
print(f"  dibaca dari CSV     : {baca_csv:>12,} byte")
print(f"  dibaca dari Parquet : {baca_par:>12,} byte")
if baca_par > 0:
    print(f"  Parquet membaca {baca_csv / baca_par:>6,.0f} kali lebih sedikit data")
print()
print("  CSV membaca seluruh berkas, karena satu baris teks memuat")
print("  ketujuh kolom berdampingan; tidak ada cara mengambil kolom suhu")
print("  tanpa melewati kolom lainnya. Parquet menyimpan tiap kolom")
print("  terpisah, dan menyertakan nilai terkecil serta terbesar tiap")
print("  blok, sehingga blok yang pasti tidak memuat suhu di atas 33")
print("  dilewati tanpa dibuka sama sekali.")

# ===============================================================
judul("e. Membaca rencananya")
# ===============================================================
print("  Parquet:")
spark.read.parquet(PARQUET_SENSOR).select("suhu").filter("suhu > 33").explain()
print()
print("  CSV:")
(spark.read.csv(CSV_SENSOR, header=True, schema=SKEMA_SENSOR)
      .select("suhu").filter("suhu > 33").explain())
print()
print("  Keduanya sama-sama menampilkan PushedFilters, dan ini sering")
print("  disalahpahami. Pada Spark 4, penyaringan memang diturunkan ke")
print("  pembaca CSV juga, tetapi yang dihemat hanya pembentukan baris")
print("  hasil; berkasnya tetap harus dibaca dan diurai seluruhnya.")
print()
print("  Pembedanya ada pada kata Batched. Parquet berbunyi Batched: true")
print("  dan membaca per blok kolom, sedangkan CSV berbunyi Batched: false")
print("  dan membaca baris demi baris. Angka pada bagian (d) adalah")
print("  akibat nyata dari perbedaan itu.")

# ===============================================================
judul("f. Menyimpan terpartisi menurut kolom")
# ===============================================================
# partitionBy membuat satu subfolder untuk tiap nilai. Ini padanan
# langsung dari PARTITIONED BY pada tabel Hive di Pertemuan 6.
folder = "data/sensor_per_lokasi"
shutil.rmtree(folder, ignore_errors=True)
df.write.mode("overwrite").partitionBy("lokasi").parquet(folder)

import os
isi = sorted(d for d in os.listdir(folder) if d.startswith("lokasi="))
print(f"  Subfolder yang terbentuk : {isi}")
print()
print("  Kueri yang menyebut lokasi kini tidak perlu membuka subfolder")
print("  lain sama sekali. Perhatikan PartitionFilters pada rencana:")
print()
spark.read.parquet(folder).filter("lokasi = 'GH-A'").select("suhu").explain()

print()
print("  Hati-hati memilih kolom partisi. Kolom dengan ribuan nilai")
print("  berbeda, misalnya id_sensor atau waktu sampai detik, akan")
print("  menghasilkan ribuan folder berisi berkas kecil-kecil, dan itu")
print("  justru memperlambat semuanya. Pilih kolom yang nilainya sedikit")
print("  dan sering dipakai menyaring, seperti tanggal atau lokasi.")

# ===============================================================
judul("g. Kapan tetap memakai CSV")
# ===============================================================
print("  Parquet unggul untuk DATA YANG DIOLAH. CSV tetap dipakai untuk")
print("  data yang DIPERTUKARKAN: dikirim ke orang lain, dibuka di Excel,")
print("  atau diperiksa dengan mata. Parquet berbentuk biner dan tidak")
print("  dapat dibaca tanpa alat khusus.")
print()
print("  Pola yang lazim di lapangan: terima CSV, langsung ubah ke Parquet")
print("  sekali di awal, lalu seluruh pengolahan berikutnya memakai")
print("  Parquet. Untuk tugas blok 11-13, lakukan hal yang sama.")
print()

spark.stop()
