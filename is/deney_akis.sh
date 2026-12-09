#!/usr/bin/env bash
# Akış hattı deneyleri (Z8, Z11). Proje klasöründe Git Bash / WSL ile:
#   bash is/deney_akis.sh tek <etiket> <watermark> <gec_orani> <hiz> <sure_s> [ek spark seçenekleri]
#   bash is/deney_akis.sh watermark      # 30 dk ve 2 dk watermark × %15 ve %30 geç veri
#   bash is/deney_akis.sh tepe           # üretici olabildiğince hızlı: işleme hızı ve gecikme
#   bash is/deney_akis.sh yeniden        # iş yarıda öldürülüp yeniden başlatılır: kayıp / çift sayım var mı?
# Spark işi önce başlar (startingOffsets=latest), sonra üretici çalışır; üreticinin gönderdiği sayı
# kanit/akis-<etiket>-uretici.txt'ye, işin ölçümleri kanit/akis-<etiket>*.{jsonl,txt}'ye yazılır.
set -u
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
GRUP=B161210069

spark_baslat() {   # $1 etiket, $2 günlük, geri kalanı spark seçenekleri
  local etiket=$1 log=$2; shift 2
  rm -f "kanit/akis-$etiket.jsonl"
  docker compose exec -T spark spark-submit is/akis_iskelet.py --etiket "$etiket" "$@" > "$log" 2>&1 &
  until grep -q "AKIŞ BAŞLADI\|Error\|Exception" "$log"; do sleep 2; done
  sleep 10                                  # ilk (boş) mikro-yığınlar geçsin
}

uretici() {        # $1 etiket, $2 geç oranı, $3 hız, $4 süre, $5 konu
  docker compose exec -T araclar python araclar/uretici.py --grup $GRUP --sablon satis \
      --gec-orani "$2" --hiz "$3" --sure "$4" --konu "$5" | tee "kanit/akis-$1-uretici.txt" | tail -1
}

tek() {            # etiket watermark gec hiz sure [ek]
  local etiket=$1 wm=$2 gec=$3 hiz=$4 sure=$5; shift 5
  local log; log=$(mktemp)
  echo "── $etiket: watermark $wm · geç oranı $gec · $hiz olay/s · $sure s"
  spark_baslat "$etiket" "$log" --watermark "$wm" --sure $((sure + 45)) "$@"
  uretici "$etiket" "$gec" "$hiz" "$sure" satislar
  wait
  tail -4 "$log"
  rm -f "$log"
}

case "${1:-}" in
  tek) shift; tek "$@" ;;
  watermark)
    tek wm30-gec15 "30 minutes" 0.15 200 90
    tek wm30-gec30 "30 minutes" 0.30 200 90
    tek wm2-gec15  "2 minutes"  0.15 200 90
    tek wm2-gec30  "2 minutes"  0.30 200 90 ;;
  tepe)
    tek tepe "30 minutes" 0.15 "${HIZ:-4000}" 60 ;;
  yeniden)
    KONU=satislar-yeniden
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
        --delete --topic $KONU > /dev/null 2>&1
    sleep 3
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
        --create --topic $KONU --partitions 8 > /dev/null 2>&1
    docker compose exec -T spark rm -rf /opt/checkpoint/akis/yeniden
    docker compose exec -T araclar python -c "
import sys; sys.path.insert(0,'/kit/araclar'); from ortak import s3
c=s3(); [c.delete_object(Bucket='islenmis',Key=o['Key']) for p in c.get_paginator('list_objects_v2').paginate(Bucket='islenmis',Prefix='akis/yeniden/') for o in p.get('Contents',[])]"
    log1=$(mktemp); log2=$(mktemp)
    echo "── yeniden başlatma deneyi: konu $KONU · 120 s üretim · iş 45. saniyede kill -9 · 20 s sonra aynı checkpoint ile yeniden"
    spark_baslat yeniden "$log1" --konu $KONU --olay-tablosu --sure 0
    ( uretici yeniden 0.15 200 120 $KONU ) &
    sleep 45
    docker compose exec -T spark pkill -9 -f "akis_iskelet.py --etiket yeniden"
    echo "   45. saniye: iş öldürüldü ($(date +%T))"
    sleep 20
    docker compose exec -T spark spark-submit is/akis_iskelet.py --etiket yeniden --konu $KONU --olay-tablosu --sure 100 > "$log2" 2>&1 &
    echo "   iş yeniden başlatıldı ($(date +%T))"
    wait
    docker compose exec -T spark spark-submit is/yeniden_kontrol.py $KONU 2>&1 | grep -v "^\s*$" | tee kanit/akis-yeniden-kontrol.txt
    rm -f "$log1" "$log2" ;;
  *) sed -n '2,8p' "$0" ;;
esac
