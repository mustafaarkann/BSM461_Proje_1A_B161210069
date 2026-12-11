"""
kanit/ altindaki deney ciktilarindan olcumleri okuyup kanit/olcumler.csv'ye ekler.

Akis deneyleri (is/deney_akis.sh), kirilma deneyi ve S3 duzeni kendi dosyalarina yaziyordu,
olcumler.csv'ye yazmiyordu. Bu betik o dosyalardaki sayilari tek tabloya tasir.
Yeni bir olcum yapmaz; sadece kanit dosyalarini okur. Ayni satir varsa tekrar eklemez.

Calistirma (proje klasorunde):  python analiz/olcumleri_topla.py
"""
import csv
import datetime as dt
import json
import re
from pathlib import Path

KANIT = Path(__file__).resolve().parent.parent / "kanit"
CSV = KANIT / "olcumler.csv"


def sayi(s):
    return float(s.replace(",", ""))


def ozet_oku(etiket):
    """akis-<etiket>-ozet.txt: stok ve ciro satirlarindaki degerler"""
    sonuc = {}
    for satir in (KANIT / f"akis-{etiket}-ozet.txt").read_text(encoding="utf-8").splitlines():
        m = re.match(r"(stok|ciro)\s+girdi ([\d,]+) · watermark'a takılıp atılan ([\d,]+) \(%([\d.]+)\) · "
                     r"mikro-yığın süresi ort\. (\d+) ms, p95 (\d+) ms · en yüksek işleme hızı ([\d,]+) satır/s", satir)
        if m:
            sonuc[m.group(1)] = {"girdi": sayi(m.group(2)), "atilan": sayi(m.group(3)), "oran": float(m.group(4)),
                                 "ort": int(m.group(5)), "p95": int(m.group(6)), "hiz": sayi(m.group(7))}
    return sonuc


def gunluk_oku(etiket, sorgu="stok"):
    """akis-<etiket>.jsonl: girdisi olan mikro-yiginlar ve son zaman"""
    kayitlar = [json.loads(s) for s in (KANIT / f"akis-{etiket}.jsonl").read_text(encoding="utf-8").splitlines() if s.strip()]
    dolu = [k for k in kayitlar if k["sorgu"] == sorgu and k["girdi"] > 0]
    zaman = kayitlar[-1]["zaman"][:19].replace("T", " ")
    return dolu, zaman


def zaman_farki(a, b):
    z = lambda s: dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    return (z(b) - z(a)).total_seconds()


satirlar = []  # olcum_adi, parametre, deger, birim, tekrar_sayisi, betik, zaman, aciklama

# 1) Watermark x gec veri orani (4 kosu)
for etiket in ["wm30-gec15", "wm30-gec30", "wm2-gec15", "wm2-gec30"]:
    o = ozet_oku(etiket)
    dolu, zaman = gunluk_oku(etiket)
    kaynak = f"kaynak kanit/akis-{etiket}-ozet.txt"
    satirlar.append(["watermark_atilan_oran", etiket, f"{o['stok']['oran']:.2f}", "%", 1, "is/deney_akis.sh watermark", zaman,
                     f"atılan {int(o['stok']['atilan'])} / girdi {int(o['stok']['girdi'])}; {kaynak}"])
    satirlar.append(["mikroyigin_sure_ort", f"{etiket}_stok", o["stok"]["ort"], "ms", len(dolu), "is/deney_akis.sh watermark", zaman,
                     f"p95 {o['stok']['p95']} ms; {kaynak}"])

# 2) Tepe yuk
o = ozet_oku("tepe")
dolu, zaman = gunluk_oku("tepe")
sure = zaman_farki(dolu[0]["zaman"], dolu[-1]["zaman"])
giris = sum(k["girdi"] for k in dolu[1:]) / sure  # ilk yigindan son yigina kadar gelen olay / gecen sure
asan = sum(1 for k in dolu if (k.get("sure_ms") or 0) > 2000)
kaynak = "kaynak kanit/akis-tepe.jsonl, akis-tepe-ozet.txt"
satirlar += [
    ["tepe_akisa_giren", "toplam", int(o["stok"]["girdi"]), "olay", 1, "is/deney_akis.sh tepe (HIZ=20000)", zaman, f"üretici 1.200.000 gönderdi; {kaynak}"],
    ["tepe_giris_hizi_ort", "stok", round(giris), "olay/s", len(dolu), "is/deney_akis.sh tepe (HIZ=20000)", zaman, f"{int(sure)} s boyunca; {kaynak}"],
    ["tepe_en_yogun_yigin", "stok", max(k["girdi"] for k in dolu), "olay", 1, "is/deney_akis.sh tepe (HIZ=20000)", zaman, f"2 s'lik tek mikro-yığın; {kaynak}"],
    ["tepe_isleme_hizi_max", "stok", int(o["stok"]["hiz"]), "satır/s", len(dolu), "is/deney_akis.sh tepe (HIZ=20000)", zaman, kaynak],
    ["tepe_isleme_hizi_max", "ciro", int(o["ciro"]["hiz"]), "satır/s", len(dolu), "is/deney_akis.sh tepe (HIZ=20000)", zaman, kaynak],
    ["mikroyigin_sure_ort", "tepe_stok", o["stok"]["ort"], "ms", len(dolu), "is/deney_akis.sh tepe (HIZ=20000)", zaman, f"p95 {o['stok']['p95']} ms; 2 s'yi aşan yığın {asan}; {kaynak}"],
    ["mikroyigin_sure_ort", "tepe_ciro", o["ciro"]["ort"], "ms", len(dolu), "is/deney_akis.sh tepe (HIZ=20000)", zaman, f"p95 {o['ciro']['p95']} ms; {kaynak}"],
    ["tepe_watermark_atilan", "stok", int(o["stok"]["atilan"]), "olay", 1, "is/deney_akis.sh tepe (HIZ=20000)", zaman, kaynak],
]

# 3) Checkpoint yeri
for etiket in ["cp-s3", "cp-yerel"]:
    o = ozet_oku(etiket)
    dolu, zaman = gunluk_oku(etiket)
    satirlar.append(["mikroyigin_sure_ort", f"{etiket}_stok", o["stok"]["ort"], "ms", len(dolu), "is/akis_iskelet.py --checkpoint " + etiket[3:],
                     zaman, f"p95 {o['stok']['p95']} ms; girdi {int(o['stok']['girdi'])} olay; kaynak kanit/akis-{etiket}-ozet.txt"])

# 4) Yeniden baslatma: Kafka'daki kayit ve Delta'daki satir
metin = (KANIT / "akis-yeniden-kontrol.txt").read_text(encoding="utf-8")
_, zaman = gunluk_oku("yeniden", "olay")
kafka = sayi(re.search(r"konusundaki kayıt\s*: ([\d,]+)", metin).group(1))
delta = sayi(re.search(r"Delta olay tablosu.*?: ([\d,]+) satır", metin).group(1))
satirlar.append(["yeniden_baslatma", "kafka_kayit", int(kafka), "kayıt", 1, "is/yeniden_kontrol.py", zaman, "tekrarlar ve kirli kayıtlar dahil; kaynak kanit/akis-yeniden-kontrol.txt"])
satirlar.append(["yeniden_baslatma", "delta_satir", int(delta), "satır", 1, "is/yeniden_kontrol.py", zaman, "kaynak kanit/akis-yeniden-kontrol.txt"])

# 5) Kirilma deneyi: uretici kuyrugunda kalan mesaj
metin = (KANIT / "kirilma-deneyi.txt").read_text(encoding="utf-8")
m = re.search(r"terminating with (\d+) messages \((\d+) bytes\)", metin)
satirlar.append(["kirilma_kayip_mesaj", "kafka_broker_durdu", int(m.group(1)), "mesaj", 1, "docker compose stop kafka", "2026-12-09 16:21",
                 f"{m.group(2)} bayt üretici kuyruğunda kaldı; kaynak kanit/kirilma-deneyi.txt"])

# 6) Olay basina bayt: S3'teki ham JSONL toplami / olay sayisi
metin = (KANIT / "s3-ham-duzen.txt").read_text(encoding="utf-8")
mib = float(re.search(r"TOPLAM\s+\d+ dosya\s+([\d.]+) MB", metin).group(1))
bayt = mib * 1048576
satirlar.append(["olay_basina_bayt", "ham_jsonl", round(bayt / 3_000_000), "B", 1, "araclar/s3_liste.py", "2026-12-09 16:39",
                 f"{mib} MiB = ~{bayt / 1e6:.0f} milyon bayt / 3.000.000 olay; kaynak kanit/s3-ham-duzen.txt"])

# 7) Spark UI gorev dagilimi (asama 7 ONCE, asama 16 tuzlama)
metin = (KANIT / "spark-ui-gorev-dagilimi.txt").read_text(encoding="utf-8")
for asama, ad in [("7", "once_sortmerge"), ("16", "tuzlama")]:
    blok = metin.split(f"Aşama {asama} ")[1]
    kayitlar = re.findall(r"/([\d,]+)", blok.split("Shuffle okuma / kayıt")[1].splitlines()[0])
    satirlar.append(["join_gorev_kayit", f"{ad}_medyan", int(sayi(kayitlar[2])), "kayıt", 8, "is/spark_ui_goruntu.py", "2026-12-09 17:49",
                     f"Spark UI aşama {asama}; kaynak kanit/spark-ui-gorev-dagilimi.txt"])
    satirlar.append(["join_gorev_kayit", f"{ad}_en_cok", int(sayi(kayitlar[4])), "kayıt", 8, "is/spark_ui_goruntu.py", "2026-12-09 17:49",
                     f"Spark UI aşama {asama}; kaynak kanit/spark-ui-gorev-dagilimi.txt"])

# Var olan satirlari tekrar ekleme
with open(CSV, encoding="utf-8", newline="") as f:
    var = {(r[0], r[1]) for r in csv.reader(f)}
yeni = [r for r in satirlar if (r[0], r[1]) not in var]
with open(CSV, "a", encoding="utf-8", newline="") as f:
    csv.writer(f, lineterminator="\n").writerows(yeni)
print(f"{len(yeni)} satır eklendi, {len(satirlar) - len(yeni)} satır zaten vardı")
for r in yeni:
    print(f"  {r[0]} / {r[1]} = {r[2]} {r[3]}")
