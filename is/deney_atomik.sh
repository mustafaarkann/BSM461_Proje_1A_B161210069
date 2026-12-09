#!/usr/bin/env bash
# Z7 atomik yazma deneyi: yazma başladıktan BEKLE saniye sonra işi kill -9 ile öldürür (Ctrl+C'nin kaba hâli).
#   bash is/deney_atomik.sh          (proje klasöründe, Git Bash / WSL)
# Çıktı: kanit/atomik-deney.txt
set -u
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
BEKLE=${BEKLE:-6}
LOG=kanit/atomik-deney.txt
: > "$LOG"
kaydet() { echo "$*" | tee -a "$LOG"; }

kaydet "# Atomik yazma deneyi — $(date '+%Y-%m-%d %H:%M:%S'), kesme: yazma başladıktan ${BEKLE} s sonra kill -9"
docker compose exec -T spark spark-submit is/atomik_deney.py hazirla 2>&1 | grep -E "HAZIR|Error" | tee -a "$LOG"

for hedef in delta parquet; do
  kaydet ""
  kaydet "── Yarıda kesilen overwrite: $hedef"
  tmp=$(mktemp)
  docker compose exec -T spark spark-submit is/atomik_deney.py yaz "$hedef" > "$tmp" 2>&1 &
  until grep -q "YAZMA BASLADI" "$tmp"; do sleep 1; done
  sleep "$BEKLE"
  docker compose exec -T spark pkill -9 -f "atomik_deney.py yaz" || true
  wait 2>/dev/null
  grep -E "YAZMA" "$tmp" | tee -a "$LOG"
  kaydet "   → ${BEKLE} s sonra süreç öldürüldü"
  rm -f "$tmp"
done

kaydet ""
kaydet "── Kesintiden sonra iki hedef okunuyor"
docker compose exec -T spark spark-submit is/atomik_deney.py kontrol 2>&1 | grep -E "DELTA|PARQUET|klasörde" | tee -a "$LOG"
