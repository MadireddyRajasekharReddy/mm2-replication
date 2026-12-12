#!/usr/bin/env bash
# import-dashboards.sh - push grafana/dashboards/*.json to Grafana over the HTTP API.
#
#   GRAFANA_TOKEN=<token> grafana/import-dashboards.sh [--overwrite] [--folder-uid UID] [file.json ...]
#
# * GRAFANA_URL and GRAFANA_DS_UID come from inventory/inventory.env (or the environment);
#   the placeholder PROMETHEUS_DS_UID in the JSON is replaced with GRAFANA_DS_UID.
# * GRAFANA_TOKEN: a service-account token with Editor rights. Pass it in the environment;
#   never commit it.
# * Dashboard uids are kept as they are (mm2-replication, mm2-partitions, mm2-topic-report, mm2-lag-topics,
#   mm2-lag-partitions) because the dashboards link to each other by uid.
# * Without --overwrite, a dashboard that already exists is skipped (Grafana returns 412),
#   so the live dashboards are never replaced by accident.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
[ -f "$ROOT/inventory/inventory.env" ] && . "$ROOT/inventory/inventory.env"
: "${GRAFANA_URL:?set GRAFANA_URL}"; : "${GRAFANA_TOKEN:?set GRAFANA_TOKEN (service account token)}"
OVERWRITE=false; FOLDER=""; FILES=()
while [ $# -gt 0 ]; do case $1 in
  --overwrite) OVERWRITE=true ;; --folder-uid) FOLDER=$2; shift ;; *) FILES+=("$1") ;; esac; shift; done
[ ${#FILES[@]} -gt 0 ] || FILES=("$ROOT"/grafana/dashboards/*.json)
for f in "${FILES[@]}"; do
  DS=${GRAFANA_DS_UID:-PROMETHEUS_DS_UID}
  body=$(sed "s/PROMETHEUS_DS_UID/$DS/g" "$f" | jq --argjson ow "$OVERWRITE" --arg folder "$FOLDER" \
    '{dashboard: (. + {id: null}), overwrite: $ow, message: "import from git"} + (if $folder != "" then {folderUid: $folder} else {} end)')
  code=$(curl -s -o /tmp/gf.out -w '%{http_code}' -X POST "$GRAFANA_URL/api/dashboards/db" \
    -H "Authorization: Bearer $GRAFANA_TOKEN" -H 'Content-Type: application/json' -d "$body")
  case $code in
    200) echo "OK      $(basename "$f") -> $(jq -r .url /tmp/gf.out)" ;;
    412) echo "EXISTS  $(basename "$f") (skipped; use --overwrite to replace)" ;;
    *)   echo "FAIL    $(basename "$f") HTTP $code: $(head -c 300 /tmp/gf.out)" ;;
  esac
done
