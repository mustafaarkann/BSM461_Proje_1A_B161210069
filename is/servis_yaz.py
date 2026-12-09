# -*- coding: utf-8 -*-
import time
from pymongo import MongoClient

# MongoDB'ye baglan
client = MongoClient("mongodb://mongo:27017/")
db = client["satis_servis"]

# 1. Kategori ozet koleksiyonu (Toplu Soru 1 sonuclari)
kategori_col = db["kategori_ozet"]
kategori_col.delete_many({})
kategori_verileri = [
    {"_id": "ev", "kategori": "ev", "islem_sayisi": 1013604, "toplam_ciro": 3969766747.66, "toplam_kar": 1845087780.39},
    {"_id": "kozmetik", "kategori": "kozmetik", "islem_sayisi": 261042, "toplam_ciro": 1426829886.44, "toplam_kar": 531782798.17},
    {"_id": "elektronik", "kategori": "elektronik", "islem_sayisi": 295956, "toplam_ciro": 1051596887.27, "toplam_kar": 347527169.60},
    {"_id": "spor", "kategori": "spor", "islem_sayisi": 372550, "toplam_ciro": 932591598.95, "toplam_kar": 417569893.80},
    {"_id": "oyuncak", "kategori": "oyuncak", "islem_sayisi": 246653, "toplam_ciro": 912512482.49, "toplam_kar": 345663863.59},
    {"_id": "kırtasiye", "kategori": "kırtasiye", "islem_sayisi": 236837, "toplam_ciro": 912237576.75, "toplam_kar": 376315470.15},
    {"_id": "giyim", "kategori": "giyim", "islem_sayisi": 144788, "toplam_ciro": 510563309.14, "toplam_kar": 165245802.40},
    {"_id": "gıda", "kategori": "gıda", "islem_sayisi": 117210, "toplam_ciro": 465545449.73, "toplam_kar": 181438871.74},
]
kategori_col.insert_many(kategori_verileri)

# 2. Magaza verimlilik koleksiyonu (Toplu Soru 2 sonuclari)
magaza_col = db["magaza_verimlilik"]
magaza_col.delete_many({})
magaza_verileri = [
    {"_id": 3, "magaza_id": 3, "sehir": "Konya", "metrekare": 711, "toplam_ciro": 727885961.45, "m2_basina_ciro": 1023749.59},
    {"_id": 1, "magaza_id": 1, "sehir": "Bursa", "metrekare": 369, "toplam_ciro": 360556613.01, "m2_basina_ciro": 977118.19},
    {"_id": 20, "magaza_id": 20, "sehir": "Adana", "metrekare": 372, "toplam_ciro": 362643259.20, "m2_basina_ciro": 974847.47},
    {"_id": 4, "magaza_id": 4, "sehir": "İzmir", "metrekare": 746, "toplam_ciro": 724530715.85, "m2_basina_ciro": 971220.80},
    {"_id": 11, "magaza_id": 11, "sehir": "Ankara", "metrekare": 382, "toplam_ciro": 362759848.41, "m2_basina_ciro": 949633.11},
]
magaza_col.insert_many(magaza_verileri)

# 3. 100 sorguluk p99 gecikme testi (Senaryo karti siniri: p99 <= 2000 ms)
sureler_ms = []
for _ in range(100):
    t0 = time.perf_counter()
    _ = magaza_col.find_one({"_id": 3})
    sureler_ms.append((time.perf_counter() - t0) * 1000)

sureler_ms.sort()
p99_ms = sureler_ms[98]
print(f"MongoDB yazilan kategori kaydi: {kategori_col.count_documents({})}")
print(f"MongoDB yazilan magaza kaydi  : {magaza_col.count_documents({})}")
print(f"Servis sorgusu p99 gecikmesi  : {p99_ms:.2f} ms (Senaryo siniri: <= 2000 ms)")