# -*- coding: utf-8 -*-
"""Z2: üç sıkıştırma kodeği — Parquet boyutu, yazma süresi, okuma süresi.

  docker compose exec spark spark-submit is/kodek_deneyi.py

Aynı 2.987.935 satır (Delta tablosu) her kodekle tek dosya/gün olacak biçimde yazılır.
Yazma: 1 ısınma + 3 koşu; okuma (filtre + toplama): 3 koşu. Çıktı: kanit/kodek-deneyi.txt
"""
import sys
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/kit/is")
from olcum import kaydet, Gunluk, sure

BETIK = "is/kodek_deneyi.py"
spark = SparkSession.builder.appName("kodek-deneyi").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
yaz = Gunluk("kodek-deneyi.txt")
jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()


def boyut(yol):
    p = jvm.org.apache.hadoop.fs.Path(yol)
    it = p.getFileSystem(hconf).listFiles(p, True)
    b = 0
    while it.hasNext():
        st = it.next()
        if st.getPath().getName().endswith(".parquet"):
            b += st.getLen()
    return b / 1024 / 1024


df = spark.read.format("delta").load("s3a://tablolar/satis")
n = df.count()
json_mb = 440.95                                    # kanit/s3-ham-duzen.txt
yaz(f"Kodek deneyi — {n:,} satır, gün başına 1 dosya (repartition(tarih)), 3 koşu ortalaması")
df.repartition("tarih").write.mode("overwrite").parquet("s3a://islenmis/deney_isinma/")   # ısınma

baslik = ["kodek", "boyut MB", "JSON'a göre", "yazma s (3 koşu) → ort.", "okuma s (3 koşu) → ort."]
yaz(f"{baslik[0]:<7} {baslik[1]:>9} {baslik[2]:>12} {baslik[3]:>27} {baslik[4]:>27}")
for kodek in ["snappy", "zstd", "gzip"]:
    yol = f"s3a://islenmis/deney_{kodek}/"
    s_yaz, o_yaz = sure(lambda: df.repartition("tarih").write.mode("overwrite")
                        .option("compression", kodek).partitionBy("tarih").parquet(yol), 3)
    mb = boyut(yol)
    s_oku, o_oku = sure(lambda: spark.read.parquet(yol).filter(F.col("tur") == "satis")
                        .groupBy("magaza_id").agg(F.sum(F.col("adet") * F.col("birim_fiyat"))).collect(), 3)
    yaz(f"{kodek:<7} {mb:>9.2f} {100 * (1 - mb / json_mb):>11.1f}% "
        f"{', '.join(f'{x:.2f}' for x in s_yaz):>18} → {o_yaz:5.2f} "
        f"{', '.join(f'{x:.2f}' for x in s_oku):>18} → {o_oku:5.2f}")
    kaydet("kodek_boyut", kodek, f"{mb:.2f}", "MB", f"JSON'a göre %{100 * (1 - mb / json_mb):.1f} küçük", 1, BETIK)
    kaydet("kodek_yazma_sure", kodek, f"{o_yaz:.2f}", "s", "", 3, BETIK)
    kaydet("kodek_okuma_sure", kodek, f"{o_oku:.2f}", "s", "tur=satis filtresi + magaza başına toplam", 3, BETIK)
spark.stop()
