# -*- coding: utf-8 -*-
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

# Grafik 1: Toplu Soru 1 - Kategori Bazinda Net Ciro ve Kar (Milyar TL)
kategoriler = ["Ev", "Kozmetik", "Elektronik", "Spor", "Oyuncak", "Kırtasiye", "Giyim", "Gıda"]
ciro_milyar = [3.97, 1.43, 1.05, 0.93, 0.91, 0.91, 0.51, 0.47]
kar_milyar = [1.85, 0.53, 0.35, 0.42, 0.35, 0.38, 0.17, 0.18]

x = range(len(kategoriler))
fig, ax = plt.subplots(figsize=(9, 4.8))
ax.bar([i - 0.18 for i in x], ciro_milyar, width=0.36, label="Toplam Ciro (Milyar TL)", color="#2b5c8f")
ax.bar([i + 0.18 for i in x], kar_milyar, width=0.36, label="Toplam Kâr (Milyar TL)", color="#4ca66b")
ax.set_xticks(list(x))
ax.set_xticklabels(kategoriler, rotation=20)
ax.set_ylabel("Tutar (Milyar TL)")
ax.set_title("Toplu Soru 1: Kategori Bazında Net Ciro ve Kâr Dağılımı")
ax.legend()
ax.grid(axis="y", linestyle="--", alpha=0.5)
plt.tight_layout()
plt.savefig("kanit/grafik-1-kategori.png", dpi=150)
plt.close()

# Grafik 2: Toplu Soru 2 - En Verimli Ilk 5 Magaza (m2 Basina Ciro - Bin TL/m2)
magazalar = ["Konya (#3)", "Bursa (#1)", "Adana (#20)", "İzmir (#4)", "Ankara (#11)"]
m2_verim_bin = [1023.75, 977.12, 974.85, 971.22, 949.63]

fig, ax = plt.subplots(figsize=(8, 4.5))
bars = ax.barh(magazalar[::-1], m2_verim_bin[::-1], color="#d97724")
ax.set_xlabel("Metrekare Başına Net Ciro (Bin TL / m²)")
ax.set_title("Toplu Soru 2: Metrekare Verimliliği En Yüksek İlk 5 Mağaza")
ax.set_xlim(850, 1060)
ax.grid(axis="x", linestyle="--", alpha=0.5)
for bar in bars:
    w = bar.get_width()
    ax.text(w + 3, bar.get_y() + bar.get_height()/2, f"{w:,.2f}", va="center", fontsize=9)
plt.tight_layout()
plt.savefig("kanit/grafik-2-magaza.png", dpi=150)
plt.close()

print("Grafikler olusturuldu: kanit/grafik-1-kategori.png ve kanit/grafik-2-magaza.png")