"""
Pembuat berkas log gateway sintetis untuk praktik Spark (Pertemuan 10).

Berkas hasilnya sudah disertakan di dalam paket; skrip ini hanya perlu
dijalankan bila Anda ingin mengubah ukuran atau isinya.

    python3 buat_log_gateway.py --baris 300000 --output data/log_gateway.txt

Bentuk satu baris:
    2026-09-01 00:00:03 INFO gw-02 S014 payload diterima 7 byte
"""
import argparse
import random
from datetime import datetime, timedelta

GATEWAY = ["gw-01", "gw-02", "gw-03"]
PESAN = {
    "INFO": ["payload diterima", "heartbeat", "koneksi dibuka", "koneksi ditutup"],
    "WARN": ["sinyal lemah", "baterai rendah", "pengiriman diulang", "antrean penuh"],
    "ERROR": ["timeout", "checksum gagal", "perangkat tidak merespons", "paket rusak"],
    "DEBUG": ["buffer dikosongkan", "sinkronisasi waktu"],
}
# Bobot kemunculan tiap level, dibuat timpang seperti log sungguhan
BOBOT = [("INFO", 78), ("DEBUG", 12), ("WARN", 7), ("ERROR", 3)]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--output", default="data/log_gateway.txt")
    p.add_argument("--baris", type=int, default=300_000)
    p.add_argument("--sensor", type=int, default=20)
    p.add_argument("--mulai", default="2026-09-01 00:00:00")
    p.add_argument("--seed", type=int, default=10)
    a = p.parse_args()

    random.seed(a.seed)
    waktu = datetime.strptime(a.mulai, "%Y-%m-%d %H:%M:%S")
    level = [n for n, b in BOBOT]
    bobot = [b for n, b in BOBOT]

    # Tiga sensor sengaja dibuat lebih sering bermasalah, supaya latihan
    # "cari sensor dengan error terbanyak" punya jawaban yang jelas.
    bermasalah = {"S003": 9, "S011": 6, "S017": 4}

    with open(a.output, "w") as f:
        for _ in range(a.baris):
            waktu += timedelta(seconds=random.randint(0, 2))
            sid = f"S{random.randint(1, a.sensor):03d}"
            lv = random.choices(level, weights=bobot)[0]
            if sid in bermasalah and random.random() < bermasalah[sid] / 100:
                lv = "ERROR"
            pesan = random.choice(PESAN[lv])
            ukuran = random.randint(4, 64)
            f.write(f"{waktu:%Y-%m-%d %H:%M:%S} {lv} {random.choice(GATEWAY)} "
                    f"{sid} {pesan} {ukuran} byte\n")

    print(f"Selesai: {a.output} ({a.baris:,} baris)")


if __name__ == "__main__":
    main()
