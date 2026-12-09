# -*- coding: utf-8 -*-
import time
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("kodek-deneyi").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.format("delta").load("s3a://tablolar/satis")
jvm = spark._jvm
conf = spark._jsc.hadoopConfiguration()

print("=== 3 KODEK KARSILASTIRMASI (2.987.935 SATIR) ===")
for kodek in ["snappy", "zstd", "gzip"]:
    yol = f"s3a://islenmis/deney_{kodek}/"
    t0 = time.time()
    df.coalesce(1).write.mode("overwrite").option("compression", kodek).parquet(yol)
    yazma_s = time.time() - t0

    t1 = time.time()
    spark.read.parquet(yol).filter(F.col("tur") == "satis").agg(F.sum("adet")).collect()
    okuma_s = time.time() - t1

    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(conf)
    boyut_byte = sum(st.getLen() for st in fs.listStatus(p) if st.getPath().getName().endswith(".parquet"))
    boyut_mb = boyut_byte / (1024 * 1024)
    print(f"Kodek: {kodek:6s} | Boyut: {boyut_mb:6.2f} MB | Yazma: {yazma_s:5.2f} sn | Okuma: {okuma_s:5.2f} sn")

spark.stop()