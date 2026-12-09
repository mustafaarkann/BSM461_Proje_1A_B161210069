# -*- coding: utf-8 -*-
"""Bütün işlerin ortak ölçüm kaydedicisi.

kaydet(...)  → kanit/olcumler.csv dosyasına bir satır yazar. Aynı (olcum_adi, parametre) çifti
               daha önce yazılmışsa üzerine yazar; böylece iş yeniden çalıştırılınca eski sayı kalmaz.
gunluk(...)  → hem ekrana basar hem de verilen günlük dosyasına (kanit/*.txt) ekler.
sure(f, n)   → f'yi n kez çalıştırır, her koşunun süresini ve ortalamasını döndürür.
"""
import csv, os, time
from datetime import datetime

KANIT = "/kit/kanit"
OLCUMLER = os.path.join(KANIT, "olcumler.csv")
BASLIK = ["olcum_adi", "parametre", "deger", "birim", "tekrar_sayisi", "betik", "zaman", "aciklama"]


def kaydet(ad, parametre, deger, birim, aciklama="", tekrar=1, betik=""):
    satirlar = []
    if os.path.exists(OLCUMLER):
        with open(OLCUMLER, encoding="utf-8") as f:
            okuyucu = csv.DictReader(f)
            if okuyucu.fieldnames == BASLIK:          # eski (elle yazılmış) biçim ise baştan başla
                satirlar = [s for s in okuyucu if not (s["olcum_adi"] == ad and s["parametre"] == parametre)]
    satirlar.append({"olcum_adi": ad, "parametre": parametre, "deger": deger, "birim": birim,
                     "tekrar_sayisi": tekrar, "betik": betik,
                     "zaman": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "aciklama": aciklama})
    with open(OLCUMLER, "w", newline="", encoding="utf-8") as f:
        yazici = csv.DictWriter(f, fieldnames=BASLIK)
        yazici.writeheader()
        yazici.writerows(satirlar)


class Gunluk:
    def __init__(self, dosya_adi):
        self.yol = os.path.join(KANIT, dosya_adi)
        with open(self.yol, "w", encoding="utf-8") as f:
            f.write(f"# {dosya_adi} — {datetime.now():%Y-%m-%d %H:%M:%S}\n")

    def __call__(self, metin=""):
        print(metin, flush=True)
        with open(self.yol, "a", encoding="utf-8") as f:
            f.write(str(metin) + "\n")


def sure(islem, n=3):
    sureler = []
    for _ in range(n):
        t0 = time.perf_counter()
        islem()
        sureler.append(time.perf_counter() - t0)
    return sureler, sum(sureler) / len(sureler)
