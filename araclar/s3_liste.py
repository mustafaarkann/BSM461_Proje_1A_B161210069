# -*- coding: utf-8 -*-
"""S3'teki bir kova/önekin altındaki dosyaları klasör klasör sayar ve boyutlarını yazar.
   docker compose exec araclar python araclar/s3_liste.py ham satis/
   docker compose exec araclar python araclar/s3_liste.py islenmis satis/
"""
import sys
from collections import defaultdict
sys.path.insert(0, "/kit/araclar")
from ortak import s3

kova = sys.argv[1] if len(sys.argv) > 1 else "ham"
onek = sys.argv[2] if len(sys.argv) > 2 else ""

istemci = s3()
klasor = defaultdict(lambda: [0, 0])          # klasör -> [dosya sayısı, bayt]
for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek):
    for nesne in sayfa.get("Contents", []):
        yol = nesne["Key"].rsplit("/", 1)[0] if "/" in nesne["Key"] else "(kök)"
        klasor[yol][0] += 1
        klasor[yol][1] += nesne["Size"]

if not klasor:
    print(f"s3://{kova}/{onek} altında dosya yok.")
    sys.exit(0)

toplam_dosya = sum(d for d, _ in klasor.values())
toplam_bayt = sum(b for _, b in klasor.values())
print(f"s3://{kova}/{onek}")
for yol in sorted(klasor):
    d, b = klasor[yol]
    print(f"  {yol:<55} {d:>5} dosya  {b / 1024 / 1024:>10.2f} MB")
print(f"  {'TOPLAM':<55} {toplam_dosya:>5} dosya  {toplam_bayt / 1024 / 1024:>10.2f} MB")
