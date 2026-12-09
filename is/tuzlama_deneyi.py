# -*- coding: utf-8 -*-
import time
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder
         .appName("tuzlama-deneyi")
         .config("spark.sql.autoBroadcastJoinThreshold", "-1")  # Buyuk tablo join'i simule etmek icin broadcast kapali
         .config("spark.sql.adaptive.enabled", "false")         # Saf skew etkisini gormek icin AQE kapali
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

tablo = spark.read.format("delta").load("s3a://tablolar/satis")
urunler = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/urunler.csv")

# 1. ONCE: Normal SortMergeJoin (Carpik anahtar urun_id=1 tek bolumde yigilir)
t0 = time.time()
once = (tablo.join(urunler, "urun_id")
             .groupBy("urun_id", "kategori")
             .agg(F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro")))
once.collect()
sure_once = time.time() - t0
print(f"1. Tuzlama ONCE (Normal Join) suresi : {sure_once:.2f} saniye")

# 2. SONRA: 8 parcali Tuzlama (Salting) ile SortMergeJoin
TUZ_SAYISI = 8
tablo_tuzlu = tablo.withColumn("tuz", (F.rand(seed=42) * TUZ_SAYISI).cast("int"))
tuz_df = spark.range(0, TUZ_SAYISI).withColumnRenamed("id", "tuz")
urunler_tuzlu = urunler.crossJoin(tuz_df)

t0 = time.time()
sonra = (tablo_tuzlu.join(urunler_tuzlu, ["urun_id", "tuz"])
                    .groupBy("urun_id", "kategori")
                    .agg(F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro")))
sonra.collect()
sure_sonra = time.time() - t0
print(f"2. Tuzlama SONRA (8x Salting) suresi: {sure_sonra:.2f} saniye")
print(f"3. Fark / Iyilestirme               : {sure_once - sure_sonra:.2f} saniye (%{100*(sure_once - sure_sonra)/sure_once:.1f})")

spark.stop()