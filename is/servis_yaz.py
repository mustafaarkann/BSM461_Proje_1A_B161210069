# -*- coding: utf-8 -*-
"""Servis deposu (Z6): toplu sonuçları MongoDB'ye yükler ve erişim desenlerinin gecikmesini ölçer.

  docker compose exec araclar python is/servis_yaz.py

Toplu sonuçlar is/toplu_is.py'nin yazdığı analiz/sonuclar/*.csv dosyalarından gelir (sabit sayı yok).
Akış sonuçları (stok_durumu, magaza_ciro_canli) araclar/servis_yukleyici.py ile zaten yazılmıştır.
Her erişim deseni 1.000 kez sorgulanır; p50/p99 kanit/servis-deposu.txt ve kanit/olcumler.csv'ye yazılır.
"""
import csv, sys, time
from datetime import datetime
from pymongo import MongoClient, ReplaceOne

sys.path.insert(0, "/kit/is")
from olcum import kaydet

db = MongoClient("mongodb://mongo:27017/")["satis_servis"]
cikti = [f"# servis deposu — {datetime.now():%Y-%m-%d %H:%M:%S} · MongoDB {db.client.server_info()['version']}"]


def yukle(dosya, koleksiyon, anahtar, sayisal):
    with open(f"/kit/analiz/sonuclar/{dosya}", encoding="utf-8") as f:
        satirlar = list(csv.DictReader(f))
    islem = []
    for s in satirlar:
        for k in sayisal:
            s[k] = float(s[k]) if "." in s[k] else int(s[k])
        s["_id"] = s[anahtar]
        islem.append(ReplaceOne({"_id": s["_id"]}, s, upsert=True))      # idempotent: yeniden çalıştırmak çoğaltmaz
    db[koleksiyon].bulk_write(islem)
    cikti.append(f"{koleksiyon}: {len(satirlar)} belge upsert edildi ({dosya})")


yukle("soru1_kategori.csv", "kategori_ozet", "kategori",
      ["satis_sayisi", "iade_sayisi", "iade_orani_yuzde", "net_ciro", "net_kar"])
yukle("soru2_magaza.csv", "magaza_verimlilik", "magaza_id", ["magaza_id", "metrekare", "net_ciro", "m2_basina_ciro"])
db.magaza_verimlilik.create_index([("m2_basina_ciro", -1)])

# en güncel pencere (akış sonuçları varsa)
son_pencere = db.magaza_ciro_canli.find_one(sort=[("pencere_bas", -1)])
desenler = {
    "stok_tek_urun":        lambda: db.stok_durumu.find_one({"_id": 1}),
    "kritik_stok_listesi":  lambda: list(db.stok_durumu.find({"kritik": True}, {"urun_id": 1, "guncel_stok": 1})),
    "canli_ilk5_magaza":    lambda: list(db.magaza_ciro_canli.find({"pencere_bas": son_pencere["pencere_bas"]})
                                         .sort("sira", 1)) if son_pencere else None,
    "magaza_verimlilik_ilk5": lambda: list(db.magaza_verimlilik.find().sort("m2_basina_ciro", -1).limit(5)),
    "kategori_ozet_hepsi":  lambda: list(db.kategori_ozet.find()),
}
cikti.append(f"Belge sayıları: stok_durumu {db.stok_durumu.count_documents({})} · magaza_ciro_canli "
             f"{db.magaza_ciro_canli.count_documents({})} · kategori_ozet {db.kategori_ozet.count_documents({})} · "
             f"magaza_verimlilik {db.magaza_verimlilik.count_documents({})}")
cikti.append("Erişim deseni gecikmesi (1.000 sorgu, araclar kapsayıcısından ağ üzerinden; senaryo sınırı p99 ≤ 2.000 ms):")
for ad, sorgu in desenler.items():
    sorgu()                                                              # ısınma
    s = []
    for _ in range(1000):
        t0 = time.perf_counter()
        sorgu()
        s.append((time.perf_counter() - t0) * 1000)
    s.sort()
    p50, p99 = s[499], s[989]
    cikti.append(f"  {ad:<24} p50 {p50:6.2f} ms · p99 {p99:6.2f} ms · en büyük {s[-1]:6.2f} ms")
    kaydet("servis_sorgu_p99", ad, f"{p99:.2f}", "ms", f"p50 {p50:.2f} ms", 1000, "is/servis_yaz.py")

print("\n".join(cikti))
open("/kit/kanit/servis-deposu.txt", "w", encoding="utf-8").write("\n".join(cikti) + "\n")
