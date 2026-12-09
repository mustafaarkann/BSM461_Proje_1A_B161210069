# -*- coding: utf-8 -*-
"""Yeniden başlatma deneyinin sonucu (Z8): Kafka'daki olaylar ↔ akış işinin Delta'ya yazdıkları.

  spark-submit is/yeniden_kontrol.py satislar-yeniden

Kafka konusundaki bütün kayıtlar toplu olarak okunur, akış işiyle AYNI temizleme uygulanır ve tekil
siparis_id'ler sayılır (= sonuçta olması gereken). Delta'daki satır sayısı bundan azsa olay kaybolmuştur,
satır sayısı tekil siparis_id sayısından fazlaysa bir olay iki kez yazılmıştır.
"""
import sys
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/kit/is")
from olcum import kaydet

konu = sys.argv[1]
SEMA = "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING"
spark = SparkSession.builder.appName("yeniden-kontrol").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

k = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", konu)
     .option("startingOffsets", "earliest").load()
     .select(F.from_json(F.col("value").cast("string"), SEMA).alias("o")).select("o.*")
     .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
kafka_kayit = k.count()
gecerli = k.dropna().filter((F.col("adet") > 0) & (F.col("birim_fiyat") > 0))
beklenen = gecerli.select("siparis_id").distinct().count()

d = spark.read.format("delta").load("s3a://islenmis/akis/yeniden/olaylar")
yazilan = d.count()
tekil = d.select("siparis_id").distinct().count()
surum = spark.sql("DESCRIBE HISTORY delta.`s3a://islenmis/akis/yeniden/olaylar`").count()

print(f"Kafka '{konu}' konusundaki kayıt          : {kafka_kayit:,} (üreticinin tekrarları ve kirli kayıtlar dahil)")
print(f"  temizlendikten sonra tekil siparis_id  : {beklenen:,}  ← sonuçta olması gereken")
print(f"Delta olay tablosu (akış işinin yazdığı) : {yazilan:,} satır · {tekil:,} tekil siparis_id · {surum} commit")
print(f"Kayıp olay   : {beklenen - tekil:,}")
print(f"Çift yazılan : {yazilan - tekil:,}")
sonuc = "TAM BİR KEZ: kayıp yok, çift yok" if beklenen == tekil == yazilan else "SAPMA VAR"
print(f"Sonuç        : {sonuc}")
kaydet("yeniden_baslatma", "beklenen_tekil_olay", beklenen, "olay", f"Kafka '{konu}'", 1, "is/yeniden_kontrol.py")
kaydet("yeniden_baslatma", "kayip_olay", beklenen - tekil, "olay", "", 1, "is/yeniden_kontrol.py")
kaydet("yeniden_baslatma", "cift_yazilan_olay", yazilan - tekil, "olay", sonuc, 1, "is/yeniden_kontrol.py")
spark.stop()
