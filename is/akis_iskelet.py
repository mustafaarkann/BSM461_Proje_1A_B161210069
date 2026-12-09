# -*- coding: utf-8 -*-
import argparse, time
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
ap.add_argument("--cikti", default="konsol", choices=["konsol", "s3"])
ap.add_argument("--watermark", default="30 minutes", help="Watermark suresi (ornek: '2 minutes' veya '30 minutes')")
a = ap.parse_args()

KONU = {"log": "web-loglari", "satis": "satislar", "iot": "sensorler", "haber": "haberler"}[a.sablon]

SEMA = "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING"

spark = (SparkSession.builder
         .appName(f"akis-{a.sablon}")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# 1. Kafka'dan oku (latest: canli akis basladigi andan itibaren yeni olaylari yakalar)
ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", KONU)
       .option("startingOffsets", "latest")
       .load())

# 2. Ayristir, kirli satirlari ele ve net tutari (satis: +, iade: -) hesapla
olaylar = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                      F.col("timestamp").alias("kafka_zamani"))
              .select("o.*", "kafka_zamani")
              .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
              .dropna(subset=["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"])
              .filter((F.col("adet") > 0) & (F.col("birim_fiyat") > 0))
              .withColumn("net_tutar", F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
                                        .otherwise(-F.col("adet") * F.col("birim_fiyat"))))

# 3. Watermark + Idempotent Tekillestirme + 10 Dk Kayan Pencere (5 Dk Adim)
tekil_olaylar = (olaylar
                 .withWatermark("olay_zamani", a.watermark)
                 .dropDuplicates(["siparis_id", "olay_zamani"]))

pencereli = (tekil_olaylar
             .groupBy(F.window("olay_zamani", "10 minutes", "5 minutes"), F.col("magaza_id"))
             .agg(
                 F.count("*").alias("islem_sayisi"),
                 F.round(F.sum("net_tutar"), 2).alias("net_ciro"),
                 F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satilan_adet")
             ))

print(f"=== AKIS BASLADI | Konu: {KONU} | Watermark: {a.watermark} | Pencere: 10 dk kayan (5 dk adim) ===")

if a.cikti == "konsol":
    sorgu = (pencereli.writeStream
             .outputMode("update")
             .format("console")
             .option("truncate", False)
             .option("numRows", 15)
             .trigger(processingTime="5 seconds")
             .start())
else:
    sorgu = (pencereli.writeStream
             .outputMode("append")
             .format("parquet")
             .option("path", f"s3a://islenmis/akis/{a.sablon}/")
             .option("checkpointLocation", f"s3a://islenmis/_checkpoint/{a.sablon}/")
             .trigger(processingTime="10 seconds")
             .start())

sorgu.awaitTermination()