# -*- coding: utf-8 -*-
import argparse, time
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
a = ap.parse_args()

spark = SparkSession.builder.appName(f"toplu-{a.sablon}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

HAM = f"s3a://ham/{a.sablon}/"
PARQUET = f"s3a://islenmis/{a.sablon}/"
TABLO = f"s3a://tablolar/{a.sablon}"

# 1. Acik sema ile ham veriyi oku (gereksiz ekstra okuma yapmamak icin)
sema = T.StructType([
    T.StructField("olay_zamani", T.StringType(), True),
    T.StructField("siparis_id", T.StringType(), True),
    T.StructField("magaza_id", T.LongType(), True),
    T.StructField("urun_id", T.LongType(), True),
    T.StructField("adet", T.LongType(), True),
    T.StructField("birim_fiyat", T.DoubleType(), True),
    T.StructField("tur", T.StringType(), True),
])

t0 = time.time()
ham = spark.read.schema(sema).json(HAM)
ham = ham.withColumn("olay_zamani", F.to_timestamp("olay_zamani")).withColumn("tarih", F.to_date("olay_zamani"))
ham_say = ham.count()
print(f"1. Ham satir (acik sema ile): {ham_say:,} ({time.time()-t0:.2f} s)")

# 2. Kirli ve tekrar eden kayitlari temizle
temiz = (ham.dropna(subset=["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"])
            .filter((F.col("adet") != 0) & (F.col("birim_fiyat") != 0))
            .dropDuplicates(["siparis_id"]))
temiz_say = temiz.count()
print(f"2. Temiz tekil satir: {temiz_say:,} (Ayiklanan kirli+tekrar: {ham_say - temiz_say:,})")

# 3. Kucuk dosya problemini onleyerek (coalesce=1) Parquet yaz
t0 = time.time()
temiz.coalesce(1).write.mode("overwrite").partitionBy("tarih").parquet(PARQUET)
print(f"3. Parquet yazildi (coalesce=1 ile): {time.time()-t0:.2f} s")

# 4. Delta tablosuna yaz ve Zaman Yolculugu (Time Travel) dogrula
temiz.write.format("delta").mode("overwrite").partitionBy("tarih").save(TABLO)
temiz.withColumn("birim_fiyat", F.round("birim_fiyat", 2)).write.format("delta").mode("overwrite").partitionBy("tarih").save(TABLO)
print("4. Delta Surumleri (DESCRIBE HISTORY):")
spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "timestamp", "operation").show(truncate=False)

v0_say = spark.read.format("delta").option("versionAsOf", 0).load(TABLO).count()
v1_say = spark.read.format("delta").load(TABLO).count()
print(f"   Time Travel Dogrulama -> Version 0 satir: {v0_say:,} | Version 1 satir: {v1_say:,}")

# 5. Boyut tablolariyla Broadcast Join ve Toplu Analiz Sorulari
tablo = spark.read.format("delta").load(TABLO)
urunler = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/urunler.csv")
magazalar = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/magazalar.csv")

sorgu1 = (tablo.filter(F.col("tur") == "satis")
               .join(F.broadcast(urunler), "urun_id")
               .withColumn("ciro", F.col("adet") * F.col("birim_fiyat"))
               .withColumn("kar", F.col("adet") * (F.col("birim_fiyat") - F.col("birim_maliyet")))
               .groupBy("kategori")
               .agg(F.count("*").alias("islem_sayisi"), F.round(F.sum("ciro"), 2).alias("toplam_ciro"), F.round(F.sum("kar"), 2).alias("toplam_kar"))
               .orderBy(F.desc("toplam_ciro")))

print("5. Toplu Soru 1 (Kategori Ciro ve Kar):")
t0 = time.time()
sorgu1.show(10, truncate=False)
print(f"   Sorgu 1 suresi: {time.time()-t0:.2f} s")

sorgu2 = (tablo.filter(F.col("tur") == "satis")
               .join(F.broadcast(magazalar), "magaza_id")
               .withColumn("ciro", F.col("adet") * F.col("birim_fiyat"))
               .groupBy("magaza_id", "sehir", "metrekare")
               .agg(F.round(F.sum("ciro"), 2).alias("toplam_ciro"))
               .withColumn("m2_basina_ciro", F.round(F.col("toplam_ciro") / F.col("metrekare"), 2))
               .orderBy(F.desc("m2_basina_ciro")))

print("6. Toplu Soru 2 (En Verimli Ilk 5 Magaza - m2 Basina Ciro):")
sorgu2.show(5, truncate=False)

# 6. Fiziksel plani kanit/explain-1.txt dosyasina kaydet
plan_str = sorgu1._jdf.queryExecution().executedPlan().toString()
with open("kanit/explain-1.txt", "w", encoding="utf-8") as f:
    f.write("=== SORGU 1 FIZIKSEL PLANI (BROADCAST HASH JOIN) ===\n" + plan_str)
print("7. Fiziksel plan kanit/explain-1.txt dosyasina kaydedildi.")

spark.stop()