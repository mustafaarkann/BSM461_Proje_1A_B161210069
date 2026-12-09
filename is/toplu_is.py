# -*- coding: utf-8 -*-
"""TOPLU HAT — Şablon 2 (satis): ham JSONL (S3) → temizleme → Parquet → Delta → join + sorgu.

Çalıştırma:
  docker compose exec spark spark-submit is/toplu_is.py --sablon satis

Her sayı ekrana basılır ve ayrıca kaydedilir:
  kanit/toplu-is-cikti.txt   bu çalıştırmanın tam çıktısı
  kanit/olcumler.csv         ölçümler (ad, parametre, değer, birim, kaç kez tekrarlandı)
  kanit/explain-1.txt        Toplu Soru 1'in explain(mode="formatted") çıktısı
  analiz/sonuclar/*.csv      grafikler ve servis deposu için küçük sonuç tabloları
"""
import argparse, contextlib, csv, io, os, sys, time
from pyspark.sql import SparkSession, functions as F, types as T

sys.path.insert(0, "/kit/is")
from olcum import kaydet, Gunluk, sure

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="satis", choices=["satis"])
a = ap.parse_args()

BETIK = "is/toplu_is.py"
HAM = "s3a://ham/satis/"
PARQUET = "s3a://islenmis/satis/"
PARQUET_KUCUK = "s3a://islenmis/satis_kucuk_dosya/"     # yalnızca küçük-dosya karşılaştırması için
KARANTINA = "s3a://islenmis/karantina/satis/"
TABLO = "s3a://tablolar/satis"
SONUC = "/kit/analiz/sonuclar"
GEREKLI = ["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]

spark = (SparkSession.builder.appName("toplu-satis")
         .config("spark.sql.session.timeZone", "UTC")        # olay_zamani UTC ("...Z"); tarih bölümü UTC günü
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
yaz = Gunluk("toplu-is-cikti.txt")
os.makedirs(SONUC, exist_ok=True)

jvm = spark._jvm
hconf = spark._jsc.hadoopConfiguration()


def s3_boyut(yol):
    """Bir S3 yolunun altındaki veri dosyalarının sayısı ve toplam baytı (_delta_log, _SUCCESS hariç)."""
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(hconf)
    if not fs.exists(p):
        return 0, 0
    it = fs.listFiles(p, True)
    n = b = 0
    while it.hasNext():
        st = it.next()
        ad = st.getPath().toString()
        if "/_delta_log/" in ad or st.getPath().getName().startswith(("_", ".")):
            continue
        n += 1
        b += st.getLen()
    return n, b


def s3_sil(yol):
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(hconf)
    if fs.exists(p):
        fs.delete(p, True)


def csv_yaz(ad, satirlar, sutunlar):
    with open(os.path.join(SONUC, ad), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(sutunlar)
        for s in satirlar:
            w.writerow([s[c] for c in sutunlar])


MB = 1024 * 1024
sema = T.StructType([
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("siparis_id", T.StringType()),
    T.StructField("magaza_id", T.LongType()),
    T.StructField("urun_id", T.LongType()),
    T.StructField("adet", T.LongType()),
    T.StructField("birim_fiyat", T.DoubleType()),
    T.StructField("tur", T.StringType()),
])

yaz("=" * 70)
yaz("TOPLU HAT · şablon satis")
yaz("=" * 70)

# ── 1. Ham veri: boyut ve şema çıkarımı ↔ açık şema (Z2) ───────────────────
n_json, b_json = s3_boyut(HAM)
yaz(f"\n[1] Ham JSONL: {n_json} dosya · {b_json/MB:.2f} MB · ortalama {b_json/MB/max(n_json,1):.2f} MB/dosya")
kaydet("ham_json_boyut", "s3://ham/satis", f"{b_json/MB:.2f}", "MB", f"{n_json} dosya", 1, BETIK)

sureler_cik, ort_cik = sure(lambda: spark.read.json(HAM).count(), 3)
sureler_acik, ort_acik = sure(lambda: spark.read.schema(sema).json(HAM).count(), 3)
yaz(f"    Okuma+sayım, şema çıkarımı : {', '.join(f'{s:.2f}' for s in sureler_cik)} s → ort. {ort_cik:.2f} s")
yaz(f"    Okuma+sayım, açık şema     : {', '.join(f'{s:.2f}' for s in sureler_acik)} s → ort. {ort_acik:.2f} s")
kaydet("okuma_sure", "json_sema_cikarimi", f"{ort_cik:.2f}", "s", "spark.read.json(...).count()", 3, BETIK)
kaydet("okuma_sure", "json_acik_sema", f"{ort_acik:.2f}", "s", "spark.read.schema(sema).json(...).count()", 3, BETIK)

ham = (spark.read.schema(sema).json(HAM)
       .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
       .withColumn("tarih", F.to_date("olay_zamani")))

# ── 2. Kirli veri ve tekrarlar (Z10, Z3 idempotentlik) ─────────────────────
yaz("\n[2] Kirli veri sayımı")
eksik_ifade = [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in GEREKLI]
herhangi_eksik = F.greatest(*[F.col(c).isNull().cast("int") for c in GEREKLI])
s = ham.agg(F.count("*").alias("toplam"), F.sum(herhangi_eksik).alias("eksik_satir"), *eksik_ifade).first()
yaz(f"    Toplam ham satır          : {s['toplam']:,}")
yaz(f"    En az bir alanı boş satır : {s['eksik_satir']:,}")
for c in GEREKLI:
    yaz(f"      boş {c:<12}: {s[c]:,}")
yaz(f"      (alan başına toplam {sum(s[c] for c in GEREKLI):,}; fark, birden çok alanı boş satırlardan gelir)")
kaydet("ham_satir", "toplam", s["toplam"], "satir", "", 1, BETIK)
kaydet("kirli_eksik_alan", "en_az_bir_alan_bos", s["eksik_satir"], "satir", "", 1, BETIK)
for c in GEREKLI:
    kaydet("kirli_eksik_alan", c, s[c], "satir", "bu alanı boş olan satır", 1, BETIK)

eksiksiz = ham.dropna(subset=GEREKLI)
gecersiz = eksiksiz.filter((F.col("adet") <= 0) | (F.col("birim_fiyat") <= 0)).count()
gecerli = eksiksiz.filter((F.col("adet") > 0) & (F.col("birim_fiyat") > 0))
n_gecerli = gecerli.count()
n_tekil_siparis = gecerli.select("siparis_id").distinct().count()
n_tam_satir_tekil = gecerli.distinct().count()
tekrar = n_gecerli - n_tekil_siparis
yaz(f"    adet<=0 ya da fiyat<=0    : {gecersiz:,}")
yaz(f"    Tekrar eden olay          : {tekrar:,}  (aynı siparis_id ikinci kez)")
yaz(f"    Satırın tamamı aynı tekrar: {n_gecerli - n_tam_satir_tekil:,}  (eşitse tekrarlar birebir kopya)")
kaydet("kirli_gecersiz_deger", "adet_veya_fiyat_<=0", gecersiz, "satir", "", 1, BETIK)
kaydet("tekrar_eden_olay", "ayni_siparis_id", tekrar, "satir", "", 1, BETIK)

# Tekrarlar ayıklanmasaydı sonuç ne kadar değişirdi? (H3 idempotentlik)
net_ifade = (F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
              .when(F.col("tur") == "iade", -F.col("adet") * F.col("birim_fiyat"))
              .otherwise(0.0))
ciro_tekrarli = gecerli.agg(F.sum(net_ifade)).first()[0]
temiz = gecerli.dropDuplicates(["siparis_id"])
ciro_tekil = temiz.agg(F.sum(net_ifade)).first()[0]
yaz(f"    Net ciro tekrarlarla      : {ciro_tekrarli:,.2f} TL")
yaz(f"    Net ciro tekilleştirilmiş : {ciro_tekil:,.2f} TL  → fark {ciro_tekrarli-ciro_tekil:,.2f} TL "
    f"(%{100*(ciro_tekrarli-ciro_tekil)/ciro_tekil:.3f})")
kaydet("idempotentlik_ciro_farki", "tekrarlar_ayiklanmasa", f"{ciro_tekrarli-ciro_tekil:.2f}", "TL",
       f"net ciro %{100*(ciro_tekrarli-ciro_tekil)/ciro_tekil:.3f} fazla çıkardı", 1, BETIK)

# Kirli satırlar atılmıyor, karantinaya alınıyor (sonra incelenebilsin diye)
karantina = ham.filter(herhangi_eksik == 1).unionByName(
    eksiksiz.filter((F.col("adet") <= 0) | (F.col("birim_fiyat") <= 0)))
karantina.coalesce(1).write.mode("overwrite").parquet(KARANTINA)
n_temiz = temiz.count()
yaz(f"    Karantinaya yazıldı       : {KARANTINA}")
yaz(f"    Temiz tekil satır         : {n_temiz:,}  (ayıklanan {s['toplam'] - n_temiz:,})")
kaydet("temiz_satir", "tekil_gecerli", n_temiz, "satir", "", 1, BETIK)

# ── 3. Parquet: küçük dosya ↔ birleştirilmiş (Z2, Z4) ──────────────────────
yaz("\n[3] Parquet yazımı (snappy, tarih=... bölümlü)")
t0 = time.perf_counter()
temiz.write.mode("overwrite").partitionBy("tarih").parquet(PARQUET_KUCUK)
t_kucuk = time.perf_counter() - t0
n_k, b_k = s3_boyut(PARQUET_KUCUK)
t0 = time.perf_counter()
temiz.repartition("tarih").write.mode("overwrite").partitionBy("tarih").parquet(PARQUET)
t_birlesik = time.perf_counter() - t0
n_b, b_b = s3_boyut(PARQUET)
yaz(f"    Doğrudan yazım     : {n_k} dosya · {b_k/MB:.2f} MB · ort. {b_k/1024/max(n_k,1):.0f} KB/dosya · {t_kucuk:.2f} s")
yaz(f"    repartition(tarih) : {n_b} dosya · {b_b/MB:.2f} MB · ort. {b_b/MB/max(n_b,1):.2f} MB/dosya · {t_birlesik:.2f} s")
yaz(f"    JSON → Parquet     : {b_json/MB:.2f} MB → {b_b/MB:.2f} MB (%{100*(1-b_b/b_json):.1f} küçülme, {b_json/b_b:.1f}x)")
kaydet("parquet_dosya_sayisi", "dogrudan_yazim", n_k, "dosya", f"ort. {b_k/1024/max(n_k,1):.0f} KB", 1, BETIK)
kaydet("parquet_dosya_sayisi", "repartition_tarih", n_b, "dosya", f"ort. {b_b/MB/max(n_b,1):.2f} MB", 1, BETIK)
kaydet("parquet_boyut", "snappy_repartition_tarih", f"{b_b/MB:.2f}", "MB", f"JSON'a göre %{100*(1-b_b/b_json):.1f} küçük", 1, BETIK)
s3_sil(PARQUET_KUCUK)

# ── 4. Aynı sorgu: JSON ↔ Parquet (Z2) ─────────────────────────────────────
yaz("\n[4] Aynı sorgu iki biçimde (son 3 gün, mağaza başına satış cirosu) — 3'er koşu")
son_gun = spark.read.parquet(PARQUET).agg(F.max("tarih")).first()[0]
ilk3 = F.date_sub(F.lit(son_gun), 2)


def sorgu_z2(df):
    return (df.filter((F.col("tarih") >= ilk3) & (F.col("tur") == "satis"))
              .groupBy("magaza_id").agg(F.sum(F.col("adet") * F.col("birim_fiyat"))).collect())


sur_j, ort_j = sure(lambda: sorgu_z2(ham), 3)
sur_p, ort_p = sure(lambda: sorgu_z2(spark.read.parquet(PARQUET)), 3)
yaz(f"    JSON    : {', '.join(f'{x:.2f}' for x in sur_j)} s → ort. {ort_j:.2f} s")
yaz(f"    Parquet : {', '.join(f'{x:.2f}' for x in sur_p)} s → ort. {ort_p:.2f} s  ({ort_j/ort_p:.1f}x hızlı)")
kaydet("ayni_sorgu_sure", "json", f"{ort_j:.2f}", "s", "son 3 gün, magaza başına ciro", 3, BETIK)
kaydet("ayni_sorgu_sure", "parquet", f"{ort_p:.2f}", "s", "son 3 gün, magaza başına ciro", 3, BETIK)

# ── 5. Delta: iki sürüm, zaman yolculuğu (Z7) ──────────────────────────────
yaz("\n[5] Delta tablosu — sürüm 0: son gün hariç · sürüm 1: son gün eklenir")
s3_sil(TABLO)                                    # temiz bir geçmişle başla
spark.conf.set("spark.sql.parquet.compression.codec", "zstd")   # kodek deneyinin kararı (kanit/kodek-deneyi.txt)
pq = spark.read.parquet(PARQUET)
pq.filter(F.col("tarih") < F.lit(son_gun)).write.format("delta").mode("overwrite").partitionBy("tarih").save(TABLO)
pq.filter(F.col("tarih") == F.lit(son_gun)).write.format("delta").mode("append").partitionBy("tarih").save(TABLO)
gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "timestamp", "operation", "operationMetrics")
for r in gecmis.orderBy("version").collect():
    yaz(f"    sürüm {r['version']} · {r['operation']:<6} · {r['timestamp']} · eklenen satır: {r['operationMetrics'].get('numOutputRows')}")
v0 = spark.read.format("delta").option("versionAsOf", 0).load(TABLO).count()
v1 = spark.read.format("delta").load(TABLO).count()
yaz(f"    versionAsOf 0 → {v0:,} satır · güncel (sürüm 1) → {v1:,} satır · fark {v1-v0:,} (= {son_gun} günü)")
kaydet("delta_surum_satir", "versionAsOf_0", v0, "satir", f"{son_gun} hariç", 1, BETIK)
kaydet("delta_surum_satir", "surum_1", v1, "satir", f"{son_gun} eklendi", 1, BETIK)

# ── 6. Toplu sorular: boyut tablolarıyla join (Z5) ─────────────────────────
yaz("\n[6] Toplu sorular")
tablo = spark.read.format("delta").load(TABLO)
urunler = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/urunler.csv")
magazalar = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/magazalar.csv")
isaret = F.when(F.col("tur") == "satis", 1).otherwise(-1)          # iade ciroyu ve kârı düşürür

sorgu1 = (tablo.filter(F.col("tur").isin("satis", "iade"))
          .join(F.broadcast(urunler), "urun_id")
          .groupBy("kategori")
          .agg(F.sum((F.col("tur") == "satis").cast("int")).alias("satis_sayisi"),
               F.sum((F.col("tur") == "iade").cast("int")).alias("iade_sayisi"),
               F.round(F.sum(isaret * F.col("adet") * F.col("birim_fiyat")), 2).alias("net_ciro"),
               F.round(F.sum(isaret * F.col("adet") * (F.col("birim_fiyat") - F.col("birim_maliyet"))), 2).alias("net_kar"))
          .withColumn("iade_orani_yuzde", F.round(100 * F.col("iade_sayisi") / F.col("satis_sayisi"), 2))
          .orderBy(F.desc("net_ciro")))

tampon = io.StringIO()
with contextlib.redirect_stdout(tampon):
    sorgu1.explain(mode="formatted")
with open("/kit/kanit/explain-1.txt", "w", encoding="utf-8") as f:
    f.write("=== Toplu Soru 1: kategori başına net ciro ve kâr — explain(mode=\"formatted\") ===\n\n")
    f.write(tampon.getvalue())
yaz("    explain(mode=formatted) → kanit/explain-1.txt")

sur_s1, ort_s1 = sure(lambda: sorgu1.collect(), 3)
s1 = sorgu1.collect()
yaz(f"    Soru 1 süresi: {', '.join(f'{x:.2f}' for x in sur_s1)} s → ort. {ort_s1:.2f} s (broadcast join)")
kaydet("toplu_soru1_sure", "broadcast_join", f"{ort_s1:.2f}", "s", "kategori net ciro/kâr", 3, BETIK)
yaz(f"    {'kategori':<11} {'satış':>9} {'iade':>7} {'iade%':>6} {'net ciro (TL)':>18} {'net kâr (TL)':>18}")
for r in s1:
    yaz(f"    {r['kategori']:<11} {r['satis_sayisi']:>9,} {r['iade_sayisi']:>7,} {r['iade_orani_yuzde']:>6} "
        f"{r['net_ciro']:>18,.2f} {r['net_kar']:>18,.2f}")
csv_yaz("soru1_kategori.csv", s1, ["kategori", "satis_sayisi", "iade_sayisi", "iade_orani_yuzde", "net_ciro", "net_kar"])

sorgu2 = (tablo.filter(F.col("tur").isin("satis", "iade"))
          .groupBy("magaza_id").agg(F.round(F.sum(isaret * F.col("adet") * F.col("birim_fiyat")), 2).alias("net_ciro"))
          .join(F.broadcast(magazalar), "magaza_id")
          .withColumn("m2_basina_ciro", F.round(F.col("net_ciro") / F.col("metrekare"), 2))
          .orderBy(F.desc("m2_basina_ciro")))
s2 = sorgu2.collect()
yaz(f"\n    Soru 2 — metrekare başına net ciro (20 mağaza)")
yaz(f"    {'mağaza':>6} {'şehir':<12} {'m²':>5} {'net ciro (TL)':>18} {'TL/m²':>14}")
for r in s2:
    yaz(f"    {r['magaza_id']:>6} {r['sehir']:<12} {r['metrekare']:>5} {r['net_ciro']:>18,.2f} {r['m2_basina_ciro']:>14,.2f}")
csv_yaz("soru2_magaza.csv", s2, ["magaza_id", "sehir", "metrekare", "net_ciro", "m2_basina_ciro"])

# Zaman desenleri (Z10: "veride saate ve güne bağlı desenleri gösterin") — Türkiye saati
gun_adi = F.element_at(F.array(*[F.lit(g) for g in ["Pazar", "Pazartesi", "Salı", "Çarşamba", "Perşembe", "Cuma", "Cumartesi"]]),
                       F.dayofweek("tarih"))
desen = (tablo.filter(F.col("tur").isin("satis", "iade"))
         .withColumn("saat_tr", F.hour(F.from_utc_timestamp("olay_zamani", "Europe/Istanbul")))
         .groupBy("tarih", "saat_tr")
         .agg(F.count("*").alias("islem"), F.round(F.sum(isaret * F.col("adet") * F.col("birim_fiyat")), 2).alias("net_ciro"))
         .withColumn("gun", gun_adi)
         .withColumn("tarih", F.col("tarih").cast("string"))
         .orderBy("tarih", "saat_tr"))
csv_yaz("desen_gun_saat.csv", desen.collect(), ["tarih", "gun", "saat_tr", "islem", "net_ciro"])
yaz("    Sonuç tabloları → analiz/sonuclar/ (soru1_kategori, soru2_magaza, desen_gun_saat)")

# ── 7. Bölüm anahtarı adayları ve sıcak nokta (Z3) ─────────────────────────
yaz("\n[7] Bölüm anahtarı adayları — 8 bölüme dağıtınca en dolu ÷ ortalama")
toplam = tablo.count()


def bolum_dengesi(df, sutunlar):
    b = df.groupBy(F.pmod(F.hash(*sutunlar), F.lit(8)).alias("b")).count().collect()
    sayilar = [r["count"] for r in b]
    return max(sayilar) / (toplam / 8)


tuzlu = tablo.withColumn("tuz", (F.rand(seed=42) * 8).cast("int"))
for ad, df, sut in [("urun_id", tablo, ["urun_id"]), ("magaza_id", tablo, ["magaza_id"]),
                    ("tarih", tablo, ["tarih"]), ("urun_id+tuz(8)", tuzlu, ["urun_id", "tuz"])]:
    en_buyuk = df.groupBy(*sut).count().agg(F.max("count")).first()[0]
    oran = bolum_dengesi(df, sut)
    yaz(f"    {ad:<15} en büyük anahtar %{100*en_buyuk/toplam:5.2f} · en dolu bölüm ÷ ortalama = {oran:.2f}")
    kaydet("sicak_nokta_en_buyuk_anahtar", ad, f"{100*en_buyuk/toplam:.2f}", "yuzde", "", 1, BETIK)
    kaydet("sicak_nokta_bolum_orani", ad, f"{oran:.2f}", "kat", "8 bölüm; 1.00 = mükemmel denge", 1, BETIK)

yaz("\nBitti. Ölçümler → kanit/olcumler.csv")
spark.stop()
