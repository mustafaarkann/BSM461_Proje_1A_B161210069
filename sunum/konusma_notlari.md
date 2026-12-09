# Sunum konuşma notları — Grup B161210069

Süre 12 dakika; 10. dakikada sunum kesilir. Konuşmacılar: Mustafa Arkan (slayt 1–6), Eray Kaya (7–11), Murat Haktan Balım (12–18). Sırayı değiştirirseniz slaytlardaki konuşmacı etiketlerini de değiştirin.

## 1. Satış olaylarının uçtan uca hattı

Süre: 0:00–0:15. Konuşmacı: Mustafa Arkan. Grubu ve şablonu tanıtın: Şablon 2, satış. Sunum üç bölüm: Mustafa Arkan mimari ve depolama (0:00–3:20), Eray Kaya ölçülü kararlar (3:20–6:20), Murat Haktan Balım sistem çalışırken, kırılma ve bulgular (6:20–10:00). 10. dakikada sunum kesilir.

## 2. 20 mağaza, dört soru

Süre: 0:15–0:50 (35 s). Konuşmacı: Mustafa Arkan. Senaryo kartımız: 20 mağazalı bir zincir; kasa satışları, iadeler ve depo stok girişleri olay olarak geliyor. Ortalama saniyede 12.000, en yoğun saatte 96.000 olay. Sistem dört soruyu cevaplıyor. İki akış sorusu saniyeler içinde: stoğu 20'nin altına düşen ürünler ve 10 dakikalık kayan pencerede ilk 5 mağaza. İki toplu soru günde bir: kategori başına net ciro ve kâr, mağaza başına metrekare verimliliği. Kısıtlar: uyarı 5 saniye içinde çıkmalı, geç gelen veride kayıp en fazla %1 olmalı.

## 3. Bir olay kaynağı, iki yol, bir servis deposu

Süre: 0:50–1:50 (1 dk). Konuşmacı: Mustafa Arkan. Soldan sağa okuyun. Akış yolu: kitin üreticisi olayları acks=all ve idempotent üreticiyle Kafka'ya yazar; konu satislar, 8 bölüm, anahtar urun_id (aynı ürünün olayları aynı bölümde sıralı kalır). Spark Structured Streaming 30 dakikalık watermark ve tekilleştirmeyle 2 saniyede bir iki soruyu günceller: kritik stok (stok 20'nin altı) ve 10 dakikalık kayan pencerede ilk 5 mağaza. Sonuçlar Kafka'daki stok-durumu ve magaza-ciro konularına, oradan servis_yukleyici ile MongoDB'ye upsert edilir. Toplu yol: ham JSONL S3'te tarih= klasörlerinde durur; Spark eksik ve tekrar eden kayıtları karantinaya ayırır, Parquet (zstd) ve Delta'ya yazar, boyut tablolarıyla broadcast join yapıp iki toplu soruyu cevaplar. Olay başına 154 bayt ölçtük; günde 160 GB, 3 yılda 175 TB ham (zstd ile 14,2 TB). Olası soru: Neden 8 bölüm? Kitte çekirdek sayısı tüketiciyi zaten sınırlıyor; üretimde tepe yük için 24 bölüm öneriyoruz (96.000 ÷ bölüm başına ~5.300 olay/s ≈ 18, büyüme payıyla 24).

## 4. Günde 160 GB, üç yılda 175 TB ham veri

Süre: 1:50–2:20 (30 s). Konuşmacı: Mustafa Arkan. Olay başına bayt tahmin değil, ölçüm: S3'teki ham JSONL 462 milyon bayt, 3 milyon olay, olay başına 154 bayt. Ortalama 12.000 olay/s ile günde 1,04 milyar olay, 160 GB; 3 yılda 175 TB ham. Parquet ve zstd ile kendi verimizde ham JSON'un %8,1'i kalıyor: 14,2 TB, üretimde 3 kopyayla 42,6 TB. Kararlar: tepeye göre planlıyoruz, çünkü ortalamaya göre kurarsak tepede saniyede 84.000 olay birikir. Dağıtık sistem, çünkü veri birkaç TB'ın üstünde ve sürekli büyüyor. Olası soru: gerçek ölçekte ilk ne tıkanır? Akış işinde sıcak ürünün bölümü: tepede urun_id 1 tek bölüme saniyede ~19.700 olay getirir. 10 katta yatay ölçekleme ve soğuk depolama, 100 katta mağazada ön toplulaştırma.

## 5. JSON'dan Parquet'e: 5 kat hızlı sorgu

Süre: 2:20–2:50 (30 s). Konuşmacı: Mustafa Arkan. Ham katman JSONL kalıyor: kaynaktan geldiği gibi, yeniden işlenebilir. İşlenmiş katman Parquet: 440 MB'tan 48 MB'a, aynı sorgu 1,77 s'den 0,36 s'ye. JSON'u açık şemayla okuyoruz: şema çıkarımı 2,49 s, açık şemayla 0,56 s. Kodek zstd: gzip'ten yalnızca %2 büyük ama yazması %33 hızlı; snappy'den %26 küçük, 3 yılda 5 TB fark. explain() çıktısında PushedFilters (tur filtresi diskten okurken uygulanıyor) ve ReadSchema (9 sütundan 4'ü) görülüyor. Nesne deposunda düzen tarih= klasörleri; S3'te rename yok, klasör listelemek HTTP isteği: bu yüzden az ve büyük dosya, üretimde 128–256 MB hedef, Delta OPTIMIZE.

## 6. Yazma yarıda kesildi: Delta sağlam kaldı

Süre: 2:50–3:20 (30 s). Konuşmacı: Mustafa Arkan. Tablo biçimi olmasaydı ne olurdu sorusunu deneyle cevapladık. Aynı veriyi bir Delta tablosuna ve çıplak bir Parquet klasörüne yazdık, ikisinin üzerine overwrite başlattık ve 6. saniyede kill -9 ile öldürdük. Delta: yarım yazma commit olmadığı için okuyucu eski 2.987.935 satırı eksiksiz görüyor. Parquet: overwrite eski dosyaları önce sildi, yenileri _temporary altında kaldı; klasör okunamıyor, veri kayıp. Gerçekte bu, gece işinin yarıda kalıp sabah raporunun hata vermesi ya da sessizce eksik veriyle yanlış çıkması demek. Delta'da okuyucu ya eski ya yeni sürümü görür, arası yok. Zaman yolculuğu: versionAsOf 0 ile bir önceki sürüm okunuyor; yanlış yüklemeyi geri almak için. Sonraki bölüm: Eray Kaya.

## 7. Watermark 30 dakika: geç veri kaybı %0

Süre: 3:20–4:10 (50 s). Konuşmacı: Eray Kaya. Bu kararı her üye cevaplayabilmeli. Deney: is/deney_akis.sh watermark, dört koşu; her koşuda üretici 90 saniye boyunca saniyede 200 olay gönderdi. Sayıma girmeyen olay sayısı Spark'ın kendi ölçtüğü numRowsDroppedByWatermark değeri. 30 dakikada hiçbir olay atılmadı; 2 dakikada %15 geç veride %13,38, %30 geç veride %27,32 atıldı. Neden kayıp geç oranının neredeyse tamamı? Geç olaylar 30 saniye ile 30 dakika arasında geciktiği için 2 dakikalık watermark bunların yaklaşık %95'ini dışarıda bırakır. Neden daha uzun değil? Senaryodaki en büyük gecikme 30 dakika; daha uzun watermark kaybı azaltmaz, yalnızca durum belleğini ve kesinleşme gecikmesini büyütür. Uyarı süresinden ödün yok: sonuç 2 saniyede bir güncel hâliyle yayınlanır, geç olay gelince düzeltilir. Akışa girenin gönderilenden fazla olması (18.039 ve 18.000): üreticinin bilerek gönderdiği tekrarlar; dropDuplicates ile ayıklanır.

## 8. Anahtar urun_id, ama bir ürün trafiğin beşte biri

Süre: 4:10–4:40 (30 s). Konuşmacı: Eray Kaya. Üç aday anahtarın verisini 8 bölüme dağıtıp en dolu bölümün ortalamaya oranını ölçtük. urun_id 2,20; magaza_id 2,86; tarih 3,95 (hafta sonu günleri yoğun, en kötüsü). Seçim urun_id: aynı ürünün olayları aynı bölümde sıralı kalır, stok doğru hesaplanır. Ama 500 üründen biri, urun_id 1, olayların %20,57'si; eşit dağılımda %0,2 olurdu. Tuzlama dengeyi 1,43'e indiriyor; bunun bedelini bir sonraki slaytta ölçtük. Tutarlılık seçimi: stok ve para söz konusu, yanlış bir "stok var" cevabı kısa süre cevap verememekten pahalı; bu yüzden bölünmede tutarlılık. Bölünme yokken de gecikme pahasına tutarlılık: PC/EC.

## 9. Sıcak ürüne broadcast join: %48 hızlanma

Süre: 4:40–5:20 (40 s). Konuşmacı: Eray Kaya. Bir önceki slayttaki sıcak ürünün join'e etkisi. is/tuzlama_deneyi.py broadcast'i ve AQE'yi kapatıp sort-merge join'i zorladı; 1 ısınma ve her durum için 3 koşu. Tuzlama dengeyi 2,20'den 1,43'e indirdi ama süreyi 0,71 s'den 0,83 s'ye çıkardı (%17 yavaş). Broadcast join büyük tarafı hiç shuffle etmediği için sıcak anahtar tek göreve toplanmıyor: 0,37 s, %48 hızlanma. Spark UI'da gördüğümüz: ÖNCE durumunda join aşamasında görev medyanı 381.028 kayıt, en dolu görev 819.922 kayıt ve diske taşan tek görev o (19 MiB bellek, 1,8 MiB disk). Olası soru: Akışta da sıcak ürün sorun mu? Evet, tepede urun_id 1 tek başına ~19.700 olay/s getirir, bir görev ~5.300 olay/s işler; akışta anahtarı tuzlamak gerekir. Bölüm sayısını artırmak bunu çözmez çünkü aynı anahtar hep aynı bölüme düşer.

## 10. Checkpoint yerel diskte: mikro-yığın 13 kat kısa

Süre: 5:20–5:50 (30 s). Konuşmacı: Eray Kaya. İlk sürümde checkpoint S3'teydi ve mikro-yığın ortalama 13,3 saniye sürdü (p95 14,1 s): 5 saniyelik uyarı sınırı tutmuyordu. Aynı işi aynı yükle yerel diskte checkpoint ile çalıştırdık: 1,0 s (p95 1,15 s). Neden bu kadar fark: her mikro-yığın birkaç küçük dosya yazıyor; S3'te her biri ayrı HTTP isteği ve rename yok, kopyala-sil var. Bedelini biliyoruz: kapsayıcı silinirse checkpoint gider, iş latest ofsetten başlar ve aradaki olaylar işlenmez; bunu kırılma noktası olarak da yazdık. Üretimde HDFS gibi dağıtık ama hızlı bir checkpoint deposu.

## 11. Erişim desenine göre MongoDB: p99 < 0,5 ms

Süre: 5:50–6:20 (30 s). Konuşmacı: Eray Kaya. Depoyu erişim desenine göre seçtik. Akış sonuçları sürekli değişen küçük belgeler: 500 ürünün stok durumu, pencere başına 5 mağaza. Okuyan taraf anahtarla ya da indeksli basit bir filtreyle okuyor. Beş deseni 1.000'er kez ölçtük: p99 0,25 ile 0,41 ms arasında, sınır 2.000 ms. Veri modeli: _id doğal iş anahtarı (urun_id; pencere + mağaza), yazmalar upsert, böylece aynı sonuç iki kez gelse de çift kayıt olmaz. Shard riski: pencere_bas ile shard edilirse bütün yeni yazmalar tek shard'a gider; bu yüzden hashed magaza_id ya da urun_id. Sonraki bölüm: Murat Haktan Balım.

## 12. Canlı gösterim: olay girer, 3,7 s içinde panoda

Süre: 6:20–7:40 (1 dk 20 s). Konuşmacı: Murat Haktan Balım. Süre kısa: deney_servis.sh'yi bu slayttan 1–2 dakika önce başlatın, slayta gelince yalnızca Spark UI'ı ve MongoDB sorgusunu gösterin. Sunumdan önce kiti ayağa kaldırın (docker compose --profile servis up -d) ve README'deki akış konusu adımlarını yapın. Canlı adımlar: 1) Git Bash'te bash is/deney_servis.sh; akış işi, servis yükleyici ve üretici birlikte başlar, üretici 120 saniye saniyede 200 olay gönderir. 2) Tarayıcıda localhost:4040, Structured Streaming sekmesi: giriş hızı ile işleme hızı çizgilerini gösterin; işleme girişin üstünde, yığın süresi 2 saniyelik tetiğin altında. 3) MongoDB'de stok_durumu koleksiyonunda kritik: true sorgusunu birkaç kez çalıştırıp listenin değiştiğini gösterin. Ölçümler: olayın Kafka'ya girişinden sonucun MongoDB'de okunabilir olmasına kadar p50 2.560 ms, p95 3.615 ms, p99 3.666 ms; gecikmenin büyük kısmı 2 saniyelik tetik aralığı. Canlı gösterim aksarsa sağdaki ekran görüntüsüne ya da önceden alınmış ekran kaydına geçin (yönerge yedek kayıt öneriyor).

## 13. Broker'ı durdurduk: 2.707 olay kayboldu

Süre: 7:40–8:20 (40 s). Konuşmacı: Murat Haktan Balım. Raporda 6 kırılma noktası var, 4'ünü denedik. Ana deney: tek Kafka broker'ı durdurmak. Üretici saniyede 100 olay gönderirken ve akış işi çalışırken docker compose stop kafka. Üretici önce Disconnected, sonra Connection refused verdi; kapanırken "Producer terminating with 2707 messages still in queue" yazdı; bu olaylar kayboldu. Akış işi "No resolvable bootstrap urls" ile StreamingQueryException verip durdu. Neye bakınca gördük: librdkafka günlüğündeki FAIL ve TERMINATE satırları, Spark sürücüsünün hata izi. Üretimde 3 broker ve RF 3 ile başka bir kopya birkaç saniyede lider olur, üretici yeniden dener; kasada olaylar diske yazan yerel bir kuyruğa alınır.

## 14. Akış işini öldürdük: 0 kayıp, 0 çift

Süre: 8:20–8:50 (30 s). Konuşmacı: Murat Haktan Balım. Teslim garantisini deneyle gösterdik. Üretici 120 saniye saniyede 200 olay gönderirken akış işini 45. saniyede kill -9 ile öldürdük, 20 saniye sonra aynı checkpoint ile başlattık. Sonra is/yeniden_kontrol.py Kafka konusunu baştan okuyup aynı temizliği yaptı: olması gereken 23.949 tekil olay; Delta'da 23.949 satır, hepsi tekil. Kayıp 0, çift 0. Nasıl: checkpoint hangi ofset aralığını işlediğini yazıyor, yeniden başlayınca yarım kalan yığını aynı aralıkla tekrar işliyor (en az bir kez). Delta'ya txnAppId ve txnVersion ile yazdığımız için aynı yığın ikinci kez yazılmıyor (tam bir kez). Olası soru: watermark'tan geç gelen olaylar? Onlar bilerek atılıyor ve sayıları ölçülüyor; tek istisna bu.

## 15. Tepe yük: 16.000 olay/s'de hat yetişti

Süre: 8:50–9:20 (30 s). Konuşmacı: Murat Haktan Balım. Yükü tepeye çıkarmayı denedik: üretici 60 tur boyunca turda 20.000 olay göndermeye çalıştı. Kitin tek Python üreticisi ortalama ~16.000 olay/s'ye çıkabildi; bu hızda hat yetişti: işleme hızı hep girişin üstünde, yığın süresi 2 saniyelik tetiğin altında, atılan olay 0. Ölçülen en yüksek işleme kapasitesi 42.603 satır/s; senaryodaki 96.000'in yarısından az. Dürüst olun: 96.000'i deneyemedik, ölçülen kapasiteden hesapladık. O yükte her 2 saniyelik yığın bir öncekinden büyük olur, gecikme büyür. Çözüm: bölüm başına ~5.300 olay/s işleniyor, 96.000 ÷ 5.300 ≈ 18, büyüme payıyla 24 bölüm. Sıcak ürün bölüm sayısıyla çözülmez: urun_id 1 tepede ~19.700 olay/s getirir, anahtarı tuzlamak gerekir.

## 16. 3.000.000 ham olaydan 2.987.935 temiz satır

Süre: 9:20–9:40 (20 s). Konuşmacı: Murat Haktan Balım. 3 milyon ham olayın 6.037'sinde en az bir alan boştu; bunları atmadık, karantinaya ayırdık, çünkü eksik fiyatı ortalamayla doldurmak sahte ciro üretir. 6.028 olay tekrardı, hepsi birebir kopya; ayıklamasaydık net ciro 19,9 milyon TL fazla çıkacaktı. Geriye 2.987.935 temiz satır. KVKK: veri sözlüğünde kişiyi tanımlayan alan yok, maskeleme gerekmedi; gerçek sistemde müşteri numarası eklenirse tuzlu karma kullanılır.

## 17. Ev kategorisi zincirin cirosunun %39'u

Süre: 9:40–10:00 (20 s). Konuşmacı: Murat Haktan Balım. Toplu soru 1'in cevabı. Olaylar ürün tablosuyla birleştirildi; net ciro satışlar eksi iadeler. Ev kategorisi 3,79 milyar TL ile tek başına cironun %39'u, net kârı 1,76 milyar TL (marj %46,5). Kozmetik 1,36 milyar TL. Elektronik ciroda üçüncü ama marjı %33. İade oranı her kategoride %4,4–4,5. Zaman kalırsa ikinci bulgu: metrekare verimliliğinde birinci, orta ciro kümesindeki Konya #3 (978 bin TL/m²); en çok ciro yapan iki büyük mağaza (#8 Adana, #19 Ankara) metrekarede ortada kalıyor (806 bin TL/m²). Veri kalitesi notu: 6.037 kayıtta en az bir alan boştu (karantinaya), 6.028 kayıt tekrardı (atıldı); ayıklanmasa ciro 19,9 milyon TL fazla çıkardı.

## 18. Sorular

Süre: 10:00–12:00, sorular. Üç üye birlikte. Yönerge: 10. dakikada sunum kesilir. Sorular kişiye yöneltilebilir; her üye şu cevapları bilsin. Neden 30 dk watermark? 2 dk ile %13–27 kayıp ölçtük, senaryoda en büyük gecikme 30 dk. Neden broadcast join? 0,71'den 0,37 s'ye; tuzlama bu ölçekte yavaşlattı (0,83 s). Neden checkpoint yerel diskte? S3'te mikro-yığın ort. 13,3 s, 5 s uyarı sınırını aşıyor; yerelde 1,0 s; bedeli kapsayıcı silinirse checkpoint gider, üretimde dağıtık ama hızlı depo. Neden MongoDB? Erişim anahtarla tek belge ve küçük liste; p99 0,25–0,41 ms. Teslim garantisi? Tam bir kez: checkpoint + Delta txnAppId/txnVersion; kill -9 deneyinde 0 kayıp 0 çift. Neden Parquet? JSON'a göre sorgu 1,77 s'den 0,36 s'ye, kodek zstd (35,8 MB, snappy 48,3 MB). Kaç bölüm? Kitte 8, üretimde 24.
