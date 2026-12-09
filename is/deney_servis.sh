#!/usr/bin/env bash
# Canlı uçtan uca koşu (Z6, Z9): akış işi sonuçları Kafka'ya yazar, servis yükleyici MongoDB'ye taşır,
# ardından servis deposunun erişim desenleri ölçülür. Proje klasöründe Git Bash / WSL ile:
#   bash is/deney_servis.sh            # 200 olay/s, 120 s
set -u
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
HIZ=${HIZ:-200}; SURE=${SURE:-120}
log=$(mktemp)
docker compose exec -T spark rm -rf /opt/checkpoint/akis/canli
docker compose exec -T spark spark-submit is/akis_iskelet.py --etiket canli --kafka-cikti --sure $((SURE + 45)) > "$log" 2>&1 &
until grep -q "AKIŞ BAŞLADI\|Error\|Exception" "$log"; do sleep 2; done
docker compose exec -T araclar python araclar/servis_yukleyici.py --sure $((SURE + 30)) --grup-id "olcum-$(date +%s)" &
sleep 10
docker compose exec -T araclar python araclar/uretici.py --grup B161210069 --sablon satis --hiz "$HIZ" --sure "$SURE" \
    > kanit/akis-canli-uretici.txt
wait
tail -4 "$log"; rm -f "$log"
cat kanit/servis-yukleyici.txt
docker compose exec -T araclar python is/servis_yaz.py
