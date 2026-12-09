# -*- coding: utf-8 -*-
"""Performans kararı (Z5): çarpık urun_id ile büyük join — tuzlama ÖNCE / SONRA.

  docker compose exec spark spark-submit is/tuzlama_deneyi.py

Broadcast ve AQE kapatılır: böylece Spark çarpıklığı kendiliğinden gizleyemez ve sort-merge join'deki
sıcak bölüm etkisi ölçülebilir. Her durum 1 ısınma + 3 ölçüm koşusu; ortalama kanit/olcumler.csv'ye yazılır.
Çıktı: kanit/tuzlama-deneyi.txt
"""
import sys
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/kit/is")
from olcum import kaydet, Gunluk, sure

BETIK = "is/tuzlama_deneyi.py"
TUZ = 8

spark = (SparkSession.builder.appName("tuzlama-deneyi")
         .config("spark.sql.autoBroadcastJoinThreshold", "-1")
         .config("spark.sql.adaptive.enabled", "false")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
yaz = Gunluk("tuzlama-deneyi.txt")

tablo = spark.read.format("delta").load("s3a://tablolar/satis")
urunler = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/urunler.csv")


def once():
    return (tablo.join(urunler, "urun_id")
                 .groupBy("kategori").agg(F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro")))


def sonra():
    tuzlu = tablo.withColumn("tuz", (F.rand(seed=42) * TUZ).cast("int"))
    kopya = urunler.crossJoin(spark.range(TUZ).withColumnRenamed("id", "tuz").withColumn("tuz", F.col("tuz").cast("int")))
    return (tuzlu.join(kopya, ["urun_id", "tuz"])
                 .groupBy("kategori").agg(F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro")))


def gorev_dagilimi(df):
    """Join aşamasında her shuffle bölümüne düşen satır sayısı: en dolu ÷ ortalama."""
    n = [r["count"] for r in df.groupBy(F.spark_partition_id().alias("b")).count().collect()]
    return max(n) / (sum(n) / len(n)), max(n), sum(n)


yaz("Tuzlama deneyi — broadcast ve AQE kapalı, sort-merge join, 8 shuffle bölümü")
yaz(f"Veri: {tablo.count():,} satır Delta tablosu ⋈ 500 satır urunler.csv")

# join'den hemen sonraki bölüm dağılımı (görev yükü dengesizliğinin doğrudan ölçüsü)
oran_once, en_once, top = gorev_dagilimi(tablo.join(urunler, "urun_id"))
tuzlu = tablo.withColumn("tuz", (F.rand(seed=42) * TUZ).cast("int"))
kopya = urunler.crossJoin(spark.range(TUZ).withColumnRenamed("id", "tuz").withColumn("tuz", F.col("tuz").cast("int")))
oran_sonra, en_sonra, _ = gorev_dagilimi(tuzlu.join(kopya, ["urun_id", "tuz"]))
yaz(f"Join görevlerinde en dolu ÷ ortalama: ÖNCE {oran_once:.2f} (en dolu görev {en_once:,} satır) · "
    f"SONRA {oran_sonra:.2f} (en dolu görev {en_sonra:,} satır)")
kaydet("tuzlama_gorev_dengesi", "once", f"{oran_once:.2f}", "kat", f"en dolu görev {en_once} satır", 1, BETIK)
kaydet("tuzlama_gorev_dengesi", "sonra_8_tuz", f"{oran_sonra:.2f}", "kat", f"en dolu görev {en_sonra} satır", 1, BETIK)

sure(lambda: once().collect(), 1)          # ısınma (JVM, dosya listesi önbelleği) — ölçüme katılmaz
s_once, o_once = sure(lambda: once().collect(), 3)
s_sonra, o_sonra = sure(lambda: sonra().collect(), 3)
yaz(f"ÖNCE  (urun_id tek anahtar)      : {', '.join(f'{x:.2f}' for x in s_once)} s → ort. {o_once:.2f} s")
yaz(f"SONRA (urun_id + tuz, 8 parça)   : {', '.join(f'{x:.2f}' for x in s_sonra)} s → ort. {o_sonra:.2f} s")
yaz(f"Fark: {o_once - o_sonra:+.2f} s (%{100 * (o_once - o_sonra) / o_once:.1f})")
kaydet("tuzlama_sure", "once_sortmerge", f"{o_once:.2f}", "s", "broadcast/AQE kapalı", 3, BETIK)
kaydet("tuzlama_sure", "sonra_8_tuz", f"{o_sonra:.2f}", "s", "broadcast/AQE kapalı", 3, BETIK)

# Karşılaştırma: Spark'ın varsayılanı (küçük tabloyu yayınlamak) — shuffle hiç olmaz
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
spark.conf.set("spark.sql.adaptive.enabled", "true")
s_bc, o_bc = sure(lambda: once().collect(), 3)
yaz(f"Broadcast join (varsayılan ayar)  : {', '.join(f'{x:.2f}' for x in s_bc)} s → ort. {o_bc:.2f} s")
kaydet("tuzlama_sure", "broadcast_join", f"{o_bc:.2f}", "s", "küçük tablo yayınlanınca join shuffle'ı yok", 3, BETIK)
spark.stop()
