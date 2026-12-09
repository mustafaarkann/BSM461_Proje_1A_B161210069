# -*- coding: utf-8 -*-
"""Spark UI ekran görüntüsü için (Z5): tuzlama deneyindeki iki join'i birer kez çalıştırır ve Spark UI
açık kalsın diye bekler. Ölçüm yazmaz; ölçümler is/tuzlama_deneyi.py'dedir.

  docker compose exec spark spark-submit is/spark_ui_goruntu.py      # sonra http://localhost:4040/stages/
"""
import time
from pyspark.sql import SparkSession, functions as F

TUZ = 8
spark = (SparkSession.builder.appName("tuzlama-spark-ui")
         .config("spark.sql.autoBroadcastJoinThreshold", "-1")
         .config("spark.sql.adaptive.enabled", "false")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
tablo = spark.read.format("delta").load("s3a://tablolar/satis")
urunler = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/urunler.csv")

spark.sparkContext.setJobDescription("ONCE: sort-merge join, anahtar urun_id")
(tablo.join(urunler, "urun_id").groupBy("kategori")
      .agg(F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro")).collect())

spark.sparkContext.setJobDescription("TUZLAMA: anahtar urun_id + tuz (8)")
tuzlu = tablo.withColumn("tuz", (F.rand(seed=42) * TUZ).cast("int"))
kopya = urunler.crossJoin(spark.range(TUZ).withColumnRenamed("id", "tuz").withColumn("tuz", F.col("tuz").cast("int")))
(tuzlu.join(kopya, ["urun_id", "tuz"]).groupBy("kategori")
      .agg(F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro")).collect())

print("SPARK UI HAZIR: http://localhost:4040/stages/", flush=True)
time.sleep(240)
spark.stop()
