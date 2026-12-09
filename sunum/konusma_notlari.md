# Sunum konuşma notları — Grup B161210069

Süre 12 dakika; 10. dakikada sunum kesilir. Her üye en az bir bölümü anlatır; [ad] yazan yerlere konuşmacıyı yazın.

## 1. Kapak

Süre: açılış, 15 saniye. Konuşmacı: [ad]. Grubu ve şablonu tanıtın: Şablon 2, satış. 20 mağazalı bir zincirin satış, iade ve stok girişi olaylarını işleyen bir hat kurduk. Sistem dört soruyu cevaplıyor: iki akış sorusu (kritik stok, canlı mağaza cirosu), iki toplu soru (kategori performansı, metrekare verimliliği). Kapaktaki köşeli parantezli üye adlarını sunumdan önce doldurun.

## 2. Omurga şeması (0–2 dk)

Süre: 0–2 dk. Konuşmacı: [ad]. Soldan sağa okuyun. Akış yolu: kitin üreticisi olayları acks=all ve idempotent üreticiyle Kafka'ya yazar; konu satislar, 8 bölüm, anahtar urun_id (aynı ürünün olayları aynı bölümde sıralı kalır). Spark Structured Streaming 30 dakikalık watermark ve tekilleştirmeyle 2 saniyede bir iki soruyu günceller: kritik stok (stok 20'nin altı) ve 10 dakikalık kayan pencerede ilk 5 mağaza. Sonuçlar Kafka'daki stok-durumu ve magaza-ciro konularına, oradan servis_yukleyici ile MongoDB'ye upsert edilir. Toplu yol: ham JSONL S3'te tarih= klasörlerinde durur; Spark eksik ve tekrar eden kayıtları karantinaya ayırır, Parquet (zstd) ve Delta'ya yazar, boyut tablolarıyla broadcast join yapıp iki toplu soruyu cevaplar. Olay başına 154 bayt ölçtük; günde 160 GB, 3 yılda 175 TB ham (zstd ile 14,2 TB). Olası soru: Neden 8 bölüm? Kitte çekirdek sayısı tüketiciyi zaten sınırlıyor; üretimde tepe yük için 24 bölüm öneriyoruz (96.000 ÷ bölüm başına ~5.300 olay/s ≈ 18, büyüme payıyla 24).

## 3. Karar 1: watermark (2–5 dk)

Süre: yaklaşık 1,5 dk. Konuşmacı: [ad]. Bu kararı her üye cevaplayabilmeli. Deney: is/deney_akis.sh watermark, dört koşu; her koşuda üretici 90 saniye boyunca saniyede 200 olay gönderdi. Sayıma girmeyen olay sayısı Spark'ın kendi ölçtüğü numRowsDroppedByWatermark değeri. 30 dakikada hiçbir olay atılmadı; 2 dakikada %15 geç veride %13,38, %30 geç veride %27,32 atıldı. Neden kayıp geç oranının neredeyse tamamı? Geç olaylar 30 saniye ile 30 dakika arasında geciktiği için 2 dakikalık watermark bunların yaklaşık %95'ini dışarıda bırakır. Neden daha uzun değil? Senaryodaki en büyük gecikme 30 dakika; daha uzun watermark kaybı azaltmaz, yalnızca durum belleğini ve kesinleşme gecikmesini büyütür. Uyarı süresinden ödün yok: sonuç 2 saniyede bir güncel hâliyle yayınlanır, geç olay gelince düzeltilir. Akışa girenin gönderilenden fazla olması (18.039 ve 18.000): üreticinin bilerek gönderdiği tekrarlar; dropDuplicates ile ayıklanır.

## 4. Karar 2: broadcast join (2–5 dk)

Süre: yaklaşık 1,5 dk. Konuşmacı: [ad]. Önce sıcak noktayı ölçtük: 500 üründen biri, urun_id 1, olayların beşte birini üretiyor. 8 bölümde en dolu bölüm ortalamanın 2,20 katı. is/tuzlama_deneyi.py broadcast'i ve AQE'yi kapatıp sort-merge join'i zorladı; 1 ısınma ve her durum için 3 koşu. Tuzlama dengeyi 2,20'den 1,43'e indirdi ama süreyi 0,71 s'den 0,83 s'ye çıkardı (%17 yavaş). Broadcast join büyük tarafı hiç shuffle etmediği için sıcak anahtar tek göreve toplanmıyor: 0,37 s, %48 hızlanma. Spark UI'da gördüğümüz: ÖNCE durumunda join aşamasında görev medyanı 381.028 kayıt, en dolu görev 819.922 kayıt ve diske taşan tek görev o (19 MiB bellek, 1,8 MiB disk). Olası soru: Akışta da sıcak ürün sorun mu? Evet, tepede urun_id 1 tek başına ~19.700 olay/s getirir, bir görev ~5.300 olay/s işler; akışta anahtarı tuzlamak gerekir. Bölüm sayısını artırmak bunu çözmez çünkü aynı anahtar hep aynı bölüme düşer.

## 5. Sistem çalışırken (5–7 dk)

Süre: 5–7 dk. Konuşmacı: [ad]. Sunumdan önce kiti ayağa kaldırın (docker compose --profile servis up -d) ve README'deki akış konusu adımlarını yapın. Canlı adımlar: 1) Git Bash'te bash is/deney_servis.sh; akış işi, servis yükleyici ve üretici birlikte başlar, üretici 120 saniye saniyede 200 olay gönderir. 2) Tarayıcıda localhost:4040, Structured Streaming sekmesi: giriş hızı ile işleme hızı çizgilerini gösterin; işleme girişin üstünde, yığın süresi 2 saniyelik tetiğin altında. 3) MongoDB'de stok_durumu koleksiyonunda kritik: true sorgusunu birkaç kez çalıştırıp listenin değiştiğini gösterin. Ölçümler: olayın Kafka'ya girişinden sonucun MongoDB'de okunabilir olmasına kadar p50 2.560 ms, p95 3.615 ms, p99 3.666 ms; gecikmenin büyük kısmı 2 saniyelik tetik aralığı. Canlı gösterim aksarsa sağdaki ekran görüntüsüne ya da önceden alınmış ekran kaydına geçin (yönerge yedek kayıt öneriyor).

## 6. Nerede kırılır? (7–9 dk)

Süre: 7–9 dk. Konuşmacı: [ad]. Raporda 6 kırılma noktası var, 4'ünü denedik. Ana deney: tek Kafka broker'ı durdurmak. Üretici önce Disconnected, sonra Connection refused verdi; kapanırken "Producer terminating with 2707 messages still in queue" yazdı; bu olaylar kayboldu. Akış işi "No resolvable bootstrap urls" ile StreamingQueryException verip durdu. Belirtiler: librdkafka günlüğündeki FAIL ve TERMINATE satırları, Spark sürücüsünün hata izi. Üretimde 3 broker ve RF 3 ile başka kopya birkaç saniyede lider olur. İkinci deney: akış işini 45. saniyede kill -9 ile öldürüp 20 saniye sonra aynı checkpoint ile başlattık; Delta'da 23.949 satır, 23.949 tekil, 0 kayıp 0 çift; teslim garantisi tam bir kez (checkpoint + idempotent yazma). Üçüncü: tepe yük; tek Python üreticisi 96.000 olay/s'ye çıkamadı, ~16.000'de yetiştik. Bunu dürüstçe söyleyin: 96.000'in davranışını ölçülen kapasiteden hesapladık, denemedik.

## 7. Analizden bir bulgu (9–10 dk)

Süre: 9–10 dk. Konuşmacı: [ad]. Toplu soru 1'in cevabı. Olaylar ürün tablosuyla birleştirildi; net ciro satışlar eksi iadeler. Ev kategorisi 3,79 milyar TL ile tek başına cironun %39'u, net kârı 1,76 milyar TL (marj %46,5). Kozmetik 1,36 milyar TL. Elektronik ciroda üçüncü ama marjı %33. İade oranı her kategoride %4,4–4,5. Zaman kalırsa ikinci bulgu: metrekare verimliliğinde birinci, orta ciro kümesindeki Konya #3 (978 bin TL/m²); en çok ciro yapan iki büyük mağaza (#8 Adana, #19 Ankara) metrekarede ortada kalıyor (806 bin TL/m²). Veri kalitesi notu: 6.037 kayıtta en az bir alan boştu (karantinaya), 6.028 kayıt tekrardı (atıldı); ayıklanmasa ciro 19,9 milyon TL fazla çıkardı.

## 8. Sorular (10–12 dk)

Süre: 10–12 dk, sorular. Yönerge: 10. dakikada sunum kesilir. Sorular kişiye yöneltilebilir; her üye şu cevapları bilsin. Neden 30 dk watermark? 2 dk ile %13–27 kayıp ölçtük, senaryoda en büyük gecikme 30 dk. Neden broadcast join? 0,71'den 0,37 s'ye; tuzlama bu ölçekte yavaşlattı (0,83 s). Neden checkpoint yerel diskte? S3'te mikro-yığın ort. 13,3 s, 5 s uyarı sınırını aşıyor; yerelde 1,0 s; bedeli kapsayıcı silinirse checkpoint gider, üretimde dağıtık ama hızlı depo. Neden MongoDB? Erişim anahtarla tek belge ve küçük liste; p99 0,25–0,41 ms. Teslim garantisi? Tam bir kez: checkpoint + Delta txnAppId/txnVersion; kill -9 deneyinde 0 kayıp 0 çift. Neden Parquet? JSON'a göre sorgu 1,77 s'den 0,36 s'ye, kodek zstd (35,8 MB, snappy 48,3 MB). Kaç bölüm? Kitte 8, üretimde 24.
