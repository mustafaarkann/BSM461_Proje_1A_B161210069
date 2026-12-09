# -*- coding: utf-8 -*-
"""Z7 / Z4: yarıda kesilen yazma — Delta tablosu ile çıplak Parquet klasörü karşılaştırması.

  spark-submit is/atomik_deney.py hazirla              # iki hedefe de ilk (sağlam) sürümü yazar
  spark-submit is/atomik_deney.py yaz delta            # "düzeltme" yazması (overwrite) — yarıda kesilir
  spark-submit is/atomik_deney.py yaz parquet
  spark-submit is/atomik_deney.py kontrol              # kesintiden sonra iki hedef de okunur

Kesme işini deney_atomik.sh yapar (yazma başladıktan birkaç saniye sonra süreci kill -9 ile öldürür).
"""
import sys
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/kit/is")
from olcum import kaydet

KAYNAK = "s3a://islenmis/satis/"
DELTA = "s3a://tablolar/satis_atomik"
CIPLAK = "s3a://islenmis/satis_atomik_ciplak/"
BETIK = "is/atomik_deney.py"

spark = SparkSession.builder.appName("atomik-deney").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()
islem = sys.argv[1]


def dosyalar(yol):
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(hconf)
    if not fs.exists(p):
        return 0, 0
    it = fs.listFiles(p, True)
    veri = gecici = 0
    while it.hasNext():
        ad = it.next().getPath().toString()
        if "_temporary" in ad:
            gecici += 1
        elif ad.endswith(".parquet"):
            veri += 1
    return veri, gecici


if islem == "hazirla":
    df = spark.read.parquet(KAYNAK)
    df.write.format("delta").mode("overwrite").save(DELTA)
    df.write.mode("overwrite").parquet(CIPLAK)
    print(f"HAZIR: iki hedefe de {df.count():,} satır yazıldı", flush=True)

elif islem == "yaz":
    hedef = sys.argv[2]
    # "düzeltme" yazması: fiyatlar 2 haneye yuvarlanır; çok dosyaya bölünerek yazma bilerek uzatılır
    df = spark.read.parquet(KAYNAK).withColumn("birim_fiyat", F.round("birim_fiyat", 2)).repartition(400)
    print(f"YAZMA BASLADI {hedef}", flush=True)
    if hedef == "delta":
        df.write.format("delta").mode("overwrite").save(DELTA)
    else:
        df.write.mode("overwrite").parquet(CIPLAK)
    print(f"YAZMA BITTI {hedef} (kesilmedi!)", flush=True)

elif islem == "kontrol":
    surumler = spark.sql(f"DESCRIBE HISTORY delta.`{DELTA}`").select("version", "operation").orderBy("version").collect()
    d_say = spark.read.format("delta").load(DELTA).count()
    print(f"DELTA  : sürümler {[(r['version'], r['operation']) for r in surumler]} · okunan satır {d_say:,}")
    v, g = dosyalar(DELTA)
    print(f"         klasörde {v} parquet dosyası (commit edilmemiş artıklar dahil) — okuyucu yalnızca _delta_log'dakileri görür")
    v, g = dosyalar(CIPLAK)
    try:
        c_say = spark.read.parquet(CIPLAK).count()
        c_durum = f"okunan satır {c_say:,}"
    except Exception as hata:
        c_say = -1
        c_durum = f"OKUNAMADI: {type(hata).__name__}: {str(hata).splitlines()[0][:160]}"
    print(f"PARQUET: klasörde {v} veri dosyası + {g} _temporary dosyası · {c_durum}")
    kaydet("atomik_deney", "delta_kesinti_sonrasi_satir", d_say, "satir", f"son sürüm {surumler[-1]['version']}", 1, BETIK)
    kaydet("atomik_deney", "ciplak_parquet_kesinti_sonrasi_satir", c_say, "satir", c_durum, 1, BETIK)
spark.stop()
