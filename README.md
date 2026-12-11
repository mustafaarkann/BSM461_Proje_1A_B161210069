# BSM461 Dönem Projesi — Grup B161210069 · Şube 1A · Şablon 2 (satış ve stok takibi)

Bir mağaza zincirinin satış, iade ve stok olaylarını işleyen uçtan uca büyük veri hattı:
**Kafka 4.0 → Spark 3.5 Structured Streaming → Kafka sonuç konuları → MongoDB 7.0** (akış) ve
**S3 (SeaweedFS) ham JSONL → Spark 3.5 → Parquet / Delta Lake 3.2 → MongoDB 7.0** (toplu).
Altyapı, dersin başlangıç kitidir (kitin kendi belgesi: [KIT_README.md](KIT_README.md)).

Rapordaki her sayının kaynağı `kanit/` klasöründedir; `kanit/olcumler.csv` bütün ölçümleri (değer, birim,
kaç kez tekrarlandığı, hangi betiğin ürettiği) tek tabloda toplar.

## Kitten farkı

| Dosya | Değişiklik |
|---|---|
| `docker-compose.yml` | S3 sağlık denetimi `localhost` yerine `127.0.0.1` adresini kullanır. Windows/WSL 2'de `localhost` IPv6'ya çözülüyor ve SeaweedFS sağlık denetimi hiç "healthy" olmuyordu. |
| `is/toplu_is.py`, `is/akis_iskelet.py` | Kitin iskeletleri bu projenin toplu ve akış hattına dönüştürüldü. |
| Diğer `is/`, `araclar/`, `analiz/` dosyaları | Bu projede eklendi (aşağıdaki tablo). |

## Sıfırdan çalıştırma

Komutlar proje klasöründe çalıştırılır. `docker compose` komutları PowerShell, cmd ya da bash'te çalışır;
`.sh` ile biten deney betikleri **Git Bash ya da WSL** ister.

### 1. Ortam (≈10 dk, ilk seferde imajlar indirilir)

```bash
docker compose --profile servis up -d          # Kafka, S3, Spark, araçlar + MongoDB
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
docker compose exec araclar python araclar/senaryo.py --grup B161210069 --sablon satis   # kanit/senaryo.txt
```

### 2. Toplu hat

```bash
# 3 milyon geçmiş olay, 7 gün (≈35 s). Aynı grup kodu aynı olayları üretir; günler ise komutun çalıştığı
# tarihe göre belirlenir: haftanın günlerine bağlı ağırlıklar yüzünden günlük toplamlar biraz kayabilir.
docker compose exec araclar python araclar/uretici.py --grup B161210069 --sablon satis --toplu 3000000 --gun 7

docker compose exec spark spark-submit is/toplu_is.py --sablon satis   # temizlik, Parquet, Delta, sorular, explain
docker compose exec spark spark-submit is/tuzlama_deneyi.py            # performans kararı: tuzlama ↔ broadcast
docker compose exec spark spark-submit is/kodek_deneyi.py              # snappy / zstd / gzip
bash is/deney_atomik.sh                                                # yarıda kesilen yazma: Delta ↔ çıplak Parquet
python analiz/grafikler.py                                             # bilgisayarda Python + matplotlib
```

### 3. Akış hattı

```bash
# Konu tasarımı: deneylerde 8 bölüm, anahtar urun_id (üretim önerisi 24 bölüm; gerekçe: rapor Bölüm 8.1)
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic satislar
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic satislar --partitions 8

# Üç ayrı terminal:
docker compose exec spark spark-submit is/akis_iskelet.py --kafka-cikti          # iki akış sorusu, Ctrl+C ile durur
docker compose exec araclar python araclar/servis_yukleyici.py                   # Kafka sonuçları → MongoDB
docker compose exec araclar python araclar/uretici.py --grup B161210069 --sablon satis --hiz 200

# Deneyler (Git Bash): watermark × geç veri oranı, tepe yük, yeniden başlatma
bash is/deney_akis.sh watermark
bash is/deney_akis.sh tepe
bash is/deney_akis.sh yeniden
HIZ=20000 bash is/deney_akis.sh tepe      # rapordaki tepe deneyi bu hızla yapıldı
```

### 4. Servis deposu

```bash
bash is/deney_servis.sh     # canlı koşu: akış → Kafka → MongoDB (uçtan uca gecikme), ardından is/servis_yaz.py
docker compose exec araclar python is/servis_yaz.py     # yalnızca toplu sonuçlar → MongoDB ve erişim desenlerinin p99'u
```

### 5. Spark UI ekran görüntüsü

```bash
docker compose exec spark spark-submit is/spark_ui_goruntu.py   # 4 dk açık kalır: http://localhost:4040/stages/
```

### 6. Ölçümleri tek tabloda toplama

Akış, kırılma ve S3 deneyleri sonuçlarını kendi dosyalarına yazar. Bu betik o dosyalardaki sayıları okuyup
`kanit/olcumler.csv`'ye ekler (yeni ölçüm yapmaz; aynı satırı iki kez eklemez):

```bash
python analiz/olcumleri_topla.py     # bilgisayarda Python 3, ek paket gerekmez
```

## Dosyalar

| Dosya | Ne yapar | Kanıt |
|---|---|---|
| `is/toplu_is.py` | Ham JSONL → temizlik (karantina) → Parquet → Delta (2 sürüm) → iki toplu soru, explain, sıcak nokta | `kanit/toplu-is-cikti.txt`, `kanit/explain-1.txt` |
| `is/tuzlama_deneyi.py` | Çarpık join: tuzlama ÖNCE/SONRA ve broadcast join, 3'er koşu | `kanit/tuzlama-deneyi.txt` |
| `is/kodek_deneyi.py` | Üç kodek: boyut, yazma ve okuma süresi | `kanit/kodek-deneyi.txt` |
| `is/atomik_deney.py`, `is/deney_atomik.sh` | Yazma yarıda öldürülür: Delta sağlam mı, çıplak Parquet ne oldu? | `kanit/atomik-deney.txt` |
| `is/akis_iskelet.py` | Kafka → watermark + tekilleştirme → kritik stok ve 10 dk kayan pencerede ilk 5 mağaza → Kafka | `kanit/akis-*.jsonl`, `kanit/akis-*-ozet.txt` |
| `is/deney_akis.sh`, `is/yeniden_kontrol.py` | Watermark, tepe yük ve yeniden başlatma deneyleri | `kanit/akis-*`, `kanit/akis-yeniden-kontrol.txt` |
| `is/deney_servis.sh` | Canlı uçtan uca koşu: akış işi + servis yükleyici + üretici, sonra servis ölçümü | `kanit/servis-yukleyici.txt`, `kanit/akis-canli*` |
| `is/spark_ui_goruntu.py` | Tuzlama deneyindeki iki join'i Spark UI'da incelemek için çalıştırıp bekler | `kanit/spark-ui-2.png`, `kanit/spark-ui-gorev-dagilimi.txt` |
| `araclar/servis_yukleyici.py` | Kafka sonuç konuları → MongoDB (idempotent upsert), uçtan uca gecikme | `kanit/servis-yukleyici.txt` |
| `is/servis_yaz.py` | Toplu sonuçlar → MongoDB, erişim desenlerinin p50/p99'u | `kanit/servis-deposu.txt` |
| `is/olcum.py` | Bütün işlerin ortak ölçüm kaydedicisi | `kanit/olcumler.csv` |
| `analiz/olcumleri_topla.py` | Akış, kırılma, S3 ve Spark UI kanıtlarındaki sayıları `olcumler.csv`'ye ekler | `kanit/olcumler.csv` |
| `analiz/grafikler.py` | Grafikler (sayılar `analiz/sonuclar/*.csv`'den okunur) | `kanit/grafik-*.png` |
| `araclar/s3_liste.py` | S3'teki klasörlerin dosya sayısı ve boyutu | `kanit/s3-ham-duzen.txt` |

Rapor: `rapor.docx` ve teslim PDF'i `BSM461_Proje_1A_B161210069.pdf`.

Ham veri depoya konmaz; yukarıdaki üretici komutuyla yeniden üretilir.
