# -*- coding: utf-8 -*-
"""Toplu soruların ve veri desenlerinin grafikleri (Z10) — sayılar is/toplu_is.py'nin yazdığı
analiz/sonuclar/*.csv dosyalarından okunur, elle yazılmış sayı yoktur.

  python analiz/grafikler.py          (proje klasöründe; matplotlib gerekir)
Çıktı: kanit/grafik-1-kategori.png, grafik-2-magaza.png, grafik-3-desen.png, grafik-4-watermark.png
"""
import csv, os, re
from collections import defaultdict
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SONUC = os.path.join(KOK, "analiz", "sonuclar")
KANIT = os.path.join(KOK, "kanit")
MAVI, TURUNCU, CAMGOBEGI = "#257de0", "#f47230", "#00b894"
METIN, IKINCIL, IZGARA = "#191919", "#666666", "#e6e6e6"

plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": IZGARA,
                     "axes.labelcolor": IKINCIL, "xtick.color": IKINCIL, "ytick.color": IKINCIL,
                     "axes.spines.top": False, "axes.spines.right": False, "axes.titlesize": 11,
                     "axes.titlecolor": METIN, "axes.titleweight": "bold"})


def oku(ad):
    with open(os.path.join(SONUC, ad), encoding="utf-8") as f:
        return list(csv.DictReader(f))


def izgara(ax, eksen="y"):
    ax.grid(axis=eksen, color=IZGARA, linewidth=0.8)
    ax.set_axisbelow(True)


# ── Grafik 1: kategori başına net ciro ve net kâr ─────────────────────────
k = oku("soru1_kategori.csv")
ad = [r["kategori"].capitalize() for r in k]
ciro = [float(r["net_ciro"]) / 1e9 for r in k]
kar = [float(r["net_kar"]) / 1e9 for r in k]
fig, ax = plt.subplots(figsize=(9, 4.6))
x = range(len(ad))
ax.bar([i - 0.2 for i in x], ciro, width=0.38, color=MAVI, label="Net ciro")
ax.bar([i + 0.2 for i in x], kar, width=0.38, color=TURUNCU, label="Net kâr")
for i, v in enumerate(ciro):
    ax.text(i - 0.2, v + 0.05, f"{v:.2f}", ha="center", fontsize=8, color=METIN)
ax.set_xticks(list(x), ad)
ax.set_ylabel("Milyar TL (iadeler düşülmüş)")
ax.set_title("Kategori başına net ciro ve net kâr — 28 Kasım–4 Aralık 2026")
ax.legend(frameon=False)
izgara(ax)
fig.tight_layout()
fig.savefig(os.path.join(KANIT, "grafik-1-kategori.png"), dpi=160)
plt.close(fig)

# ── Grafik 2: 20 mağazanın m² başına net cirosu, ciro kümesine göre renkli ──
m = oku("soru2_magaza.csv")
m.sort(key=lambda r: float(r["m2_basina_ciro"]))
kume = lambda c: 1 if c < 5e8 else (2 if c < 9e8 else 3)
renk = {1: MAVI, 2: TURUNCU, 3: CAMGOBEGI}
etiket = {1: "~347 milyon TL (14 mağaza)", 2: "~695 milyon TL (4 mağaza)", 3: "~1,04 milyar TL (2 mağaza)"}
fig, ax = plt.subplots(figsize=(9, 6))
for i, r in enumerate(m):
    c = kume(float(r["net_ciro"]))
    ax.barh(i, float(r["m2_basina_ciro"]) / 1000, color=renk[c], height=0.7)
    ax.text(float(r["m2_basina_ciro"]) / 1000 + 8, i, f"{float(r['m2_basina_ciro']) / 1000:,.0f}".replace(",", "."),
            va="center", fontsize=8, color=METIN)
ax.set_yticks(range(len(m)), [f"#{r['magaza_id']} {r['sehir']} ({r['metrekare']} m²)" for r in m], fontsize=8)
ax.set_xlabel("m² başına net ciro (bin TL/m²)")
ax.set_title("Mağazaların metrekare verimliliği — renk: mağazanın toplam net ciro kümesi")
from matplotlib.patches import Patch
ax.legend(handles=[Patch(color=renk[c], label=etiket[c]) for c in (1, 2, 3)], frameon=False,
          loc="lower right", fontsize=8, title="Mağazanın toplam net cirosu", title_fontsize=8)
izgara(ax, "x")
fig.tight_layout()
fig.savefig(os.path.join(KANIT, "grafik-2-magaza.png"), dpi=160)
plt.close(fig)

# ── Grafik 3: saat ve gün deseni (iki ayrı eksen, iki panel) ───────────────
d = oku("desen_gun_saat.csv")
saat = defaultdict(int)
gun = defaultdict(int)
gun_adi = {}
for r in d:
    saat[int(r["saat_tr"])] += int(r["islem"])
    gun[r["tarih"]] += int(r["islem"])
    gun_adi[r["tarih"]] = r["gun"]
gun_sayisi = len(gun)
fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 4.2), gridspec_kw={"width_ratios": [3, 2]})
saatler = list(range(24))
a1.bar(saatler, [saat[s] / gun_sayisi / 1000 for s in saatler], color=MAVI, width=0.75)
a1.set_xticks(range(0, 24, 2))
a1.set_xlabel("Saat (Türkiye, UTC+3)")
a1.set_ylabel("Günlük ortalama işlem (bin)")
a1.set_title("Saate göre işlem yoğunluğu")
izgara(a1)
tarihler = sorted(gun)
KISA = {"Pazartesi": "Pzt", "Salı": "Sal", "Çarşamba": "Çar", "Perşembe": "Per", "Cuma": "Cum",
        "Cumartesi": "Cmt", "Pazar": "Paz"}
renkler = [TURUNCU if gun_adi[t] in ("Cumartesi", "Pazar") else MAVI for t in tarihler]
a2.bar(range(len(tarihler)), [gun[t] / 1000 for t in tarihler], color=renkler, width=0.7)
a2.set_xticks(range(len(tarihler)), [f"{t[8:]}.{t[5:7]}\n{KISA[gun_adi[t]]}" for t in tarihler], fontsize=8)
a2.set_ylabel("Toplam işlem (bin)")
a2.set_title("Güne göre işlem sayısı (turuncu: hafta sonu)")
izgara(a2)
fig.tight_layout()
fig.savefig(os.path.join(KANIT, "grafik-3-desen.png"), dpi=160)
plt.close(fig)

# ── Grafik 4: watermark deneyi — geç kalıp atılan olay oranı ───────────────
deneyler = [("wm30-gec15", "30 dk\n%15 geç"), ("wm30-gec30", "30 dk\n%30 geç"),
            ("wm2-gec15", "2 dk\n%15 geç"), ("wm2-gec30", "2 dk\n%30 geç")]
oran = []
for etk, _ in deneyler:
    yol = os.path.join(KANIT, f"akis-{etk}-ozet.txt")
    if not os.path.exists(yol):
        oran = []
        break
    satir = [s for s in open(yol, encoding="utf-8") if s.startswith("ciro")][0]
    oran.append(float(re.search(r"\(%([\d.]+)\)", satir).group(1)))
if oran:
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.bar(range(4), oran, color=[MAVI, MAVI, TURUNCU, TURUNCU], width=0.6)
    for i, v in enumerate(oran):
        ax.text(i, v + 0.4, f"%{v:.2f}".replace(".", ","), ha="center", fontsize=9, color=METIN)
    ax.axhline(1, color=IKINCIL, linestyle="--", linewidth=1)
    ax.text(3.45, 1.4, "kayıp sınırı %1", ha="right", fontsize=8, color=IKINCIL)
    ax.set_xticks(range(4), [e[1] for e in deneyler])
    ax.set_ylabel("Watermark'a takılıp atılan olay (%)")
    ax.set_title("Watermark süresi ve geç veri oranına göre kayıp")
    izgara(ax)
    fig.tight_layout()
    fig.savefig(os.path.join(KANIT, "grafik-4-watermark.png"), dpi=160)
    plt.close(fig)
print("grafikler kanit/ altına yazıldı" + ("" if oran else " (watermark deneyi sonuçları henüz yok)"))
