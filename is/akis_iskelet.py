# -*- coding: utf-8 -*-
"""AKIŞ HATTI — Şablon 2 (satis): Kafka → temizle → watermark + tekilleştirme → iki akış sorusu.

  docker compose exec spark spark-submit is/akis_iskelet.py --sablon satis
  docker compose exec spark spark-submit is/akis_iskelet.py --sablon satis --watermark "2 minutes" --sure 150 --etiket wm2

Akış Sorusu 1 (kritik stok): ürün başına güncel stok = başlangıç stoğu + Σ(stok girişi + iade − satış);
                             20 adedin altına düşen ürünler "kritik" olarak işaretlenir.
Akış Sorusu 2 (mağaza cirosu): 10 dk'lık kayan pencerede (5 dk adım) mağaza başına net ciro; her pencerede ilk 5.

Çıktılar:
  Kafka "stok-durumu"  ve "magaza-ciro" konuları → araclar/servis_yukleyici.py → MongoDB (servis deposu)
  --olay-tablosu: tekilleştirilmiş olaylar Delta tablosuna, toplu kimliğiyle (txnVersion) idempotent yazılır
                  → yeniden başlatma deneyinde kayıp/çift sayım kontrolü (tam bir kez)
  kanit/akis-<etiket>.jsonl ve kanit/akis-<etiket>-ozet.txt: her mikro-yığının ölçümleri ve özeti
"""
import argparse, json, os, sys, time
from pyspark.sql import SparkSession, Window, functions as F

sys.path.insert(0, "/kit/is")
from olcum import kaydet

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="satis", choices=["satis"])
ap.add_argument("--konu", default="satislar")
ap.add_argument("--watermark", default="30 minutes")
ap.add_argument("--tetik", default="2 seconds", help="mikro-yığın aralığı (uyarı süresi 5 s → 2 s)")
ap.add_argument("--sure", type=int, default=0, help="kaç saniye sonra dursun (0 = Ctrl+C'ye kadar)")
ap.add_argument("--etiket", default="canli", help="checkpoint ve günlük adı; aynı etiket = kaldığı yerden devam")
ap.add_argument("--olay-tablosu", action="store_true", help="tekil olayları Delta'ya idempotent yaz")
ap.add_argument("--kafka-cikti", action="store_true", help="sonuçları Kafka'ya (servis deposu için) yaz")
ap.add_argument("--checkpoint", default="yerel", choices=["yerel", "s3"],
                help="yerel: kapsayıcı diski (hızlı) · s3: nesne deposu (üretimdeki gibi dayanıklı, ama yavaş)")
a = ap.parse_args()

KAFKA = "kafka:29092"
KRITIK_ESIK = 20
CP = (f"file:///opt/checkpoint/akis/{a.etiket}" if a.checkpoint == "yerel"
      else f"s3a://islenmis/_checkpoint/akis/{a.etiket}")
OLAY_TABLOSU = f"s3a://islenmis/akis/{a.etiket}/olaylar"
SEMA = "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING"
GUNLUK = f"/kit/kanit/akis-{a.etiket}.jsonl"

spark = (SparkSession.builder.appName(f"akis-{a.etiket}")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# 1. Kafka'dan oku
ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", a.konu)
       .option("startingOffsets", "latest")
       .option("failOnDataLoss", "false")
       .load())

# 2. Ayrıştır, kirli satırları ele; net tutar (satış +, iade −) ve stok değişimi (satış −, iade/stok girişi +)
olaylar = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                      F.col("timestamp").alias("kafka_zamani"))
              .select("o.*", "kafka_zamani")
              .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
              .dropna(subset=["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"])
              .filter((F.col("adet") > 0) & (F.col("birim_fiyat") > 0))
              .withColumn("net_tutar", F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
                                        .when(F.col("tur") == "iade", -F.col("adet") * F.col("birim_fiyat"))
                                        .otherwise(0.0))
              .withColumn("stok_degisim", F.when(F.col("tur") == "satis", -F.col("adet")).otherwise(F.col("adet"))))

# 3. Watermark + tekilleştirme: üreticinin iki kez gönderdiği olaylar (aynı siparis_id ve olay_zamani) elenir.
#    Watermark'tan daha geç gelen olay da burada atılır (numRowsDroppedByWatermark ile ölçülür).
tekil = (olaylar.withWatermark("olay_zamani", a.watermark)
                .dropDuplicates(["siparis_id", "olay_zamani"]))

baslangic = (spark.read.option("header", True).option("inferSchema", True)
             .csv("s3a://ham/satis_baslangic_stok.csv").cache())
baslangic.count()


def kafkaya(df, konu, anahtar):
    (df.select(F.col(anahtar).cast("string").alias("key"), F.to_json(F.struct(*df.columns)).alias("value"))
       .write.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("topic", konu).save())


son_durum = {"kritik": 0, "ilk5": []}


# Akış Sorusu 1 — ürün başına güncel stok ve kritik eşik
guncel_stok = {}                 # sürücüde 500 ürünün son stoğu (kritik sayımı için)


def stok_isle(df, toplu_id):
    durum = (df.join(F.broadcast(baslangic), "urun_id", "left")
               .withColumn("guncel_stok", F.coalesce("baslangic_stok", F.lit(0)) + F.col("net_degisim"))
               .withColumn("kritik", F.col("guncel_stok") < KRITIK_ESIK)
               .withColumn("hesap_zamani", F.current_timestamp())).persist()
    for r in durum.select("urun_id", "guncel_stok").collect():
        guncel_stok[r["urun_id"]] = r["guncel_stok"]
    if a.kafka_cikti:
        kafkaya(durum, "stok-durumu", "urun_id")
    durum.unpersist()
    son_durum["kritik"] = sum(1 for v in guncel_stok.values() if v < KRITIK_ESIK)


stok_sorgu = (tekil.groupBy("urun_id")
              .agg(F.sum("stok_degisim").alias("net_degisim"), F.max("kafka_zamani").alias("son_kafka"))
              .writeStream.outputMode("update").foreachBatch(stok_isle)
              .option("checkpointLocation", f"{CP}/stok").trigger(processingTime=a.tetik)
              .queryName("stok").start())


# Akış Sorusu 2 — 10 dk kayan pencerede mağaza net cirosu, her pencerede ilk 5
def ciro_isle(df, toplu_id):
    sira = Window.partitionBy("pencere_bas").orderBy(F.desc("net_ciro"))
    ilk5 = (df.withColumn("pencere_bas", F.col("window.start")).withColumn("pencere_son", F.col("window.end"))
              .drop("window").withColumn("sira", F.row_number().over(sira)).filter("sira <= 5")
              .withColumn("anahtar", F.concat_ws("|", F.col("pencere_bas").cast("string"), F.col("magaza_id")))
              .withColumn("hesap_zamani", F.current_timestamp())).persist()
    if a.kafka_cikti:
        kafkaya(ilk5, "magaza-ciro", "anahtar")
    son = ilk5.orderBy(F.desc("pencere_bas"), "sira").limit(5).collect()
    ilk5.unpersist()
    if son:
        son_durum["ilk5"] = [(r["magaza_id"], round(r["net_ciro"])) for r in son]


ciro_sorgu = (tekil.groupBy(F.window("olay_zamani", "10 minutes", "5 minutes"), "magaza_id")
              .agg(F.round(F.sum("net_tutar"), 2).alias("net_ciro"), F.count("*").alias("islem"),
                   F.max("kafka_zamani").alias("son_kafka"))
              .writeStream.outputMode("update").foreachBatch(ciro_isle)
              .option("checkpointLocation", f"{CP}/ciro").trigger(processingTime=a.tetik)
              .queryName("ciro").start())

sorgular = [stok_sorgu, ciro_sorgu]


# Yeniden başlatma deneyi: tekil olaylar Delta'ya — (txnAppId, txnVersion=toplu_id) aynı toplu iki kez
# işlenirse Delta ikinci yazmayı atlar → checkpoint + idempotent yazma = tam bir kez
def olay_yaz(df, toplu_id):
    (df.drop("kafka_zamani").write.format("delta").mode("append")
       .option("txnAppId", f"akis-{a.etiket}").option("txnVersion", toplu_id).save(OLAY_TABLOSU))


if a.olay_tablosu:
    sorgular.append(tekil.writeStream.foreachBatch(olay_yaz)
                    .option("checkpointLocation", f"{CP}/olay").trigger(processingTime=a.tetik)
                    .queryName("olay").start())

print(f"=== AKIŞ BAŞLADI | konu {a.konu} | watermark {a.watermark} | tetik {a.tetik} | etiket {a.etiket} ===", flush=True)

# 4. Ölçüm: her mikro-yığının ilerleme bilgisi kanit/akis-<etiket>.jsonl'a
goruldu = set()
toplam = {}
bas = time.time()
with open(GUNLUK, "a", encoding="utf-8") as gunluk:
    while any(q.isActive for q in sorgular):
        time.sleep(2)
        for q in sorgular:
            for p in q.recentProgress:
                k = (p["name"], p["batchId"])
                if k in goruldu:
                    continue
                goruldu.add(k)
                atilan = sum(s.get("numRowsDroppedByWatermark", 0) for s in p.get("stateOperators", []))
                kayit = {"sorgu": p["name"], "toplu": p["batchId"], "zaman": p["timestamp"],
                         "girdi": p["numInputRows"], "islenen_hiz": round(p.get("processedRowsPerSecond", 0)),
                         "sure_ms": p["durationMs"].get("triggerExecution"),
                         "watermark": p.get("eventTime", {}).get("watermark"), "geç_atilan": atilan}
                gunluk.write(json.dumps(kayit, ensure_ascii=False) + "\n")
                t = toplam.setdefault(p["name"], {"girdi": 0, "atilan": 0, "sureler": [], "hizlar": []})
                t["girdi"] += p["numInputRows"]
                t["atilan"] += atilan
                if p["numInputRows"] > 0:
                    t["sureler"].append(p["durationMs"].get("triggerExecution", 0))
                    t["hizlar"].append(p.get("processedRowsPerSecond", 0))
        gunluk.flush()
        if int(time.time() - bas) % 10 < 2:
            c = toplam.get("ciro", {})
            print(f"  {int(time.time() - bas):4d} s · ciro girdisi {c.get('girdi', 0):,} · geç atılan {c.get('atilan', 0):,} · "
                  f"kritik stoklu ürün {son_durum['kritik']} · son pencerede ilk 5 {son_durum['ilk5']}", flush=True)
        if a.sure and time.time() - bas > a.sure:
            for q in sorgular:
                q.stop()

# 5. Özet
satirlar = [f"# akış ölçüm özeti — etiket {a.etiket} · watermark {a.watermark} · tetik {a.tetik}"]
for ad, t in toplam.items():
    s = sorted(t["sureler"]) or [0]
    p95 = s[min(len(s) - 1, int(0.95 * len(s)))]
    satirlar.append(f"{ad:<5} girdi {t['girdi']:,} · watermark'a takılıp atılan {t['atilan']:,} "
                    f"(%{100 * t['atilan'] / max(t['girdi'], 1):.2f}) · mikro-yığın süresi ort. {sum(s) / len(s):.0f} ms, "
                    f"p95 {p95} ms · en yüksek işleme hızı {max(t['hizlar'] or [0]):,.0f} satır/s")
satirlar.append(f"son durum: kritik stoklu ürün {son_durum['kritik']} · son pencerede ilk 5 mağaza {son_durum['ilk5']}")
with open(f"/kit/kanit/akis-{a.etiket}-ozet.txt", "w", encoding="utf-8") as f:
    f.write("\n".join(satirlar) + "\n")
print("\n".join(satirlar), flush=True)
spark.stop()
