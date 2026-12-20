#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p logs events
case "${1:-}" in
  balanced|skewed|broadcast|aqe|hash|salt|round|tiny|compact|packed|spill|guard|safe) ;;
  *) echo "Choose balanced skewed broadcast aqe hash salt round tiny compact packed spill guard safe"; exit 2 ;;
esac
cap=64m
if [[ $1 == guard || $1 == safe ]]; then cap=1m; fi
export P=${P:-16}
log="logs/$1-$(date +%Y%m%d-%H%M%S)-$$.log"
echo "Driver log $log"
spark-submit --master "${MASTER:-local[2]}" --deploy-mode client \
 --driver-memory "${DRIVER:-1g}" --executor-memory "${MEM:-1g}" \
 --executor-cores "${CORES:-2}" --total-executor-cores "${TOTAL:-2}" \
 --conf spark.dynamicAllocation.enabled=false \
 --conf spark.driver.maxResultSize=$cap \
 --conf spark.eventLog.enabled=true --conf "spark.eventLog.dir=file://$PWD/events" \
 lab.py "$1" 2>&1 | tee "$log"
