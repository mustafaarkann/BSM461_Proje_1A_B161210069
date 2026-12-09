# -*- coding: utf-8 -*-
"""Akış sonuçlarını servis deposuna (MongoDB) taşır: Kafka "stok-durumu" ve "magaza-ciro" → upsert.

  docker compose exec araclar python araclar/servis_yukleyici.py --sure 120

Upsert anahtarı ürün (urun_id) ya da pencere|mağaza olduğu için aynı mesaj iki kez gelse de sonuç değişmez
(idempotent yazma). Her yazmada uçtan uca gecikme ölçülür: MongoDB'ye yazıldığı an − olayın Kafka'ya girdiği an
(son_kafka). Özet: kanit/servis-yukleyici.txt
"""
import argparse, json, time
from datetime import datetime, timezone
from confluent_kafka import Consumer
from pymongo import MongoClient, ReplaceOne

ap = argparse.ArgumentParser()
ap.add_argument("--sure", type=int, default=0)
ap.add_argument("--grup-id", default="servis-yukleyici", help="tüketici grubu; ölçüm koşularında yeni bir ad eski ofsetleri atlar")
a = ap.parse_args()

db = MongoClient("mongodb://mongo:27017/")["satis_servis"]
db.stok_durumu.create_index("kritik")
db.magaza_ciro_canli.create_index([("pencere_bas", -1), ("sira", 1)])
c = Consumer({"bootstrap.servers": "kafka:29092", "group.id": a.grup_id,
              "auto.offset.reset": "latest", "enable.auto.commit": True})
c.subscribe(["stok-durumu", "magaza-ciro"])


def zaman(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


gecikmeler, yazilan, bas = [], 0, time.time()
print("servis yükleyici çalışıyor (Kafka → MongoDB)", flush=True)
while not a.sure or time.time() - bas < a.sure:
    mesajlar = c.consume(500, timeout=1.0)
    islemler = {"stok-durumu": [], "magaza-ciro": []}
    son = []
    for m in mesajlar:
        if m.error():
            continue
        d = json.loads(m.value())
        if m.topic() == "stok-durumu":
            d["_id"] = d["urun_id"]
        else:
            d["_id"] = d["anahtar"]
        islemler[m.topic()].append(ReplaceOne({"_id": d["_id"]}, d, upsert=True))
        son.append(d.get("son_kafka"))
    if islemler["stok-durumu"]:
        db.stok_durumu.bulk_write(islemler["stok-durumu"], ordered=False)
    if islemler["magaza-ciro"]:
        db.magaza_ciro_canli.bulk_write(islemler["magaza-ciro"], ordered=False)
    simdi = datetime.now(timezone.utc)
    for s in son:
        if s:
            gecikmeler.append((simdi - zaman(s)).total_seconds() * 1000)
    yazilan += len(son)

g = sorted(gecikmeler) or [0]
yuzde = lambda q: g[min(len(g) - 1, int(q * len(g)))]
ozet = (f"# servis yükleyici — {datetime.now():%Y-%m-%d %H:%M:%S}\n"
        f"MongoDB'ye upsert edilen sonuç: {yazilan:,} (stok_durumu: {db.stok_durumu.count_documents({}):,} belge, "
        f"magaza_ciro_canli: {db.magaza_ciro_canli.count_documents({}):,} belge)\n"
        f"Uçtan uca gecikme (olayın Kafka'ya girişi → sonucun MongoDB'ye yazılışı), {len(gecikmeler):,} ölçüm:\n"
        f"  p50 {yuzde(0.50):,.0f} ms · p95 {yuzde(0.95):,.0f} ms · p99 {yuzde(0.99):,.0f} ms · en büyük {g[-1]:,.0f} ms\n")
print(ozet, flush=True)
open("/kit/kanit/servis-yukleyici.txt", "w", encoding="utf-8").write(ozet)
import sys; sys.path.insert(0, "/kit/is")
from olcum import kaydet
for q in (0.50, 0.95, 0.99):
    kaydet("uctan_uca_gecikme", f"p{int(q * 100)}", f"{yuzde(q):.0f}", "ms", "Kafka girişi → MongoDB yazımı", len(gecikmeler), "araclar/servis_yukleyici.py")
c.close()
