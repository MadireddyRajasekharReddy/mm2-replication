#!/usr/bin/env bash
# export-dashboards.sh - pull the live dashboards from Grafana into grafana/dashboards/
# so UI edits can be committed.   GRAFANA_TOKEN=... grafana/export-dashboards.sh
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
[ -f "$ROOT/inventory/inventory.env" ] && . "$ROOT/inventory/inventory.env"
: "${GRAFANA_URL:?}"; : "${GRAFANA_TOKEN:?}"
declare -A MAP=([mm2-replication]=mm2-replication [mm2-partitions]=mm2-partitions
                [mm2-topic-report]=mm2-topic-report [mm2-lag-topics]=mm2-lag-topics [mm2-lag-partitions]=mm2-lag-partitions)
for uid in "${!MAP[@]}"; do
  if curl -sf -H "Authorization: Bearer $GRAFANA_TOKEN" "$GRAFANA_URL/api/dashboards/uid/$uid" \
       | jq '.dashboard | del(.id)' | sed "s/${GRAFANA_DS_UID:-PROMETHEUS_DS_UID}/PROMETHEUS_DS_UID/g" > "/tmp/$uid.json"; then
    mv "/tmp/$uid.json" "$ROOT/grafana/dashboards/${MAP[$uid]}.json"; echo "exported $uid"
  else echo "not found: $uid"; fi
done
