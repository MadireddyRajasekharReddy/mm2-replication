#!/usr/bin/env bash
# Install mm2-lag-exporter (per-partition src/dst lag -> Prometheus on :LAG_EXPORTER_PORT, 9405).
# Run as root on ONE host per pipeline: msk on the logs host, ec2 on the ec2 host.
# Does NOT touch MM2 or the JMX exporter.
#
#   sudo exporters/lag-exporter/install-mm2-lag-exporter.sh --pipeline msk|ec2 [--yes] [--dry-run]
#
# Steps: render the env file from inventory/inventory.env -> validate (settings, brokers
# reachable, Kafka CLI, python, port) -> install the .py, env file and unit (only files whose
# content changed; diff + backup) -> restart only if something changed or it is not running
# -> health check on /metrics. Safe to re-run. The inventory wins: a hand-edited
# /etc/mm2-lag-exporter.env is shown as a diff and, after you confirm (or with --yes),
# backed up and replaced.
# Exit: 0 OK, 2 installed with warnings, other = failed.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
. "$ROOT/scripts/lib/common.sh"

usage() { sed -n '2,14p' "$0"; exit 1; }
PIPELINE=
while [ $# -gt 0 ]; do
  case $1 in
    --pipeline) PIPELINE=${2:-}; shift ;;
    --pipeline=*) PIPELINE=${1#*=} ;;
    msk|ec2) PIPELINE=$1 ;;                 # old style: install-mm2-lag-exporter.sh msk
    --dry-run) DRY_RUN=1 ;;
    --yes) YES=1 ;;
    -h|--help) usage ;;
    *) echo "unknown argument: $1"; usage ;;
  esac
  shift
done
case $PIPELINE in
  msk) TMPL=exporters/lag-exporter/mm2-lag-exporter.env.tmpl
       BROKER_KEYS=(SOURCE_ONE_BROKER TARGET_ONE_BROKER MM2LAG_MSK_TOPICS) ;;
  ec2) TMPL=exporters/lag-exporter/mm2-lag-exporter.ec2.env.tmpl
       BROKER_KEYS=(EC2_SRC_ONE_BROKER EC2_DST_ONE_BROKER MM2LAG_EC2_TOPICS) ;;
  *) usage ;;
esac

UNIT=mm2-lag-exporter.service
DIR=/opt/mm2-lag-exporter
ENVF=/etc/mm2-lag-exporter.env
log "lag exporter, pipeline $PIPELINE$([ "$DRY_RUN" = 1 ] && echo ' (DRY RUN)')"
need_root
load_inventory KAFKA_HOME LAG_EXPORTER_PORT "${BROKER_KEYS[@]}"
setup_build

# ---- render + validate the env file
render "$TMPL"
NEW_ENV=$BUILD_DIR/${TMPL%.tmpl}
# Parsed, not sourced: it is a systemd EnvironmentFile (unquoted values with spaces, such as
# KAFKA_HEAP_OPTS=-Xms32m -Xmx128m, would run as commands in bash).
declare -A E=()
while IFS= read -r line; do
  line=${line%$'\r'}
  [[ $line =~ ^([A-Za-z_][A-Za-z0-9_]*)=(.*)$ ]] && E[${BASH_REMATCH[1]}]=${BASH_REMATCH[2]}
done < "$NEW_ENV"
envval() { printf '%s' "${E[$1]:-}"; }
for k in MM2LAG_PIPELINE MM2LAG_SRC MM2LAG_DST MM2LAG_KAFKA_BIN MM2LAG_PORT MM2LAG_TOPICS MM2LAG_INTERVAL; do
  [ -n "$(envval $k)" ] || die "$k is empty in the rendered env file ($TMPL / inventory)"
done
for k in MM2LAG_PORT MM2LAG_INTERVAL MM2LAG_PARALLEL MM2LAG_TS_MAX_TOPICS MM2LAG_ALLOWLIST_REFRESH; do
  v=$(envval $k); [ -z "$v" ] || [[ $v =~ ^[0-9]+$ ]] || die "$k=$v is not a number"
done
[ "$(envval MM2LAG_PIPELINE)" = "$PIPELINE" ] || die "MM2LAG_PIPELINE=$(envval MM2LAG_PIPELINE), expected $PIPELINE"
if [ "$(envval MM2LAG_TOPICS)" = mm2 ] && [ -z "$(envval MM2LAG_ALLOWLIST_SOURCES)" ]; then
  die "MM2LAG_TOPICS=mm2 needs MM2LAG_ALLOWLIST_SOURCES"
fi
PORT=$(envval MM2LAG_PORT)
KBIN=$(envval MM2LAG_KAFKA_BIN)
log "settings OK (port $PORT, topics=$(envval MM2LAG_TOPICS), ts_topics=$(envval MM2LAG_TS_TOPICS))"

for side in MM2LAG_SRC MM2LAG_DST; do
  b=$(envval $side); b=${b%%,*}
  if check_tcp "$b"; then log "reachable: $side $b"; else fail_or_warn "cannot reach $side broker $b (security group / DNS?)"; fi
done
for f in kafka-get-offsets.sh kafka-console-consumer.sh; do
  [ -x "$PREFIX$KBIN/$f" ] || fail_or_warn "$KBIN/$f missing or not executable (Kafka CLI needed; KAFKA_HOME in the inventory)"
done
for src in $(envval MM2LAG_ALLOWLIST_SOURCES | tr ',' ' '); do
  case $src in file:*) [ -r "$PREFIX${src#file:}" ] || warn "allow-list file ${src#file:} not found (yet): install the MM2 config first" ;; esac
done
have python3 || die "python3 not found (yum install -y python3)"
python3 -c 'import sys; sys.exit(0 if sys.version_info >= (3, 7) else 1)' || die "python3 >= 3.7 needed, found $(python3 -V 2>&1)"
python3 -c 'import ast, sys; ast.parse(open(sys.argv[1]).read())' "$HERE/mm2_lag_exporter.py" \
  || die "mm2_lag_exporter.py does not parse"
port_owner_ok "$PORT" "$UNIT" || die "port $PORT is used by something other than $UNIT: $(ss -ltnp 2>/dev/null | grep ":$PORT " || true)"

# ---- unit file
mkdir -p "$BUILD_DIR/systemd"
cat > "$BUILD_DIR/systemd/$UNIT" <<EOF
# Written by exporters/lag-exporter/install-mm2-lag-exporter.sh - re-run it instead of editing.
[Unit]
Description=MM2 per-partition lag exporter (Prometheus :$PORT, pipeline $PIPELINE)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=root
EnvironmentFile=$ENVF
Environment=PYTHONUNBUFFERED=1 TZ=UTC
ExecStart=/usr/bin/env python3 $DIR/mm2_lag_exporter.py
Restart=always
RestartSec=10
Nice=5
MemoryMax=3G

[Install]
WantedBy=multi-user.target
EOF
# Syntax check only: on a fresh host the env file and the .py do not exist yet, and
# systemd-analyze would report that (not a real problem), so those messages are dropped.
if have systemd-analyze && [ -z "$PREFIX" ]; then
  SA=$(systemd-analyze verify "$BUILD_DIR/systemd/$UNIT" 2>&1 | grep -vE "^\$|$ENVF|$DIR/|No such file|not executable|is not a valid" || true)
  if [ -n "$SA" ]; then printf '%s\n' "$SA" >&2; warn "systemd-analyze reported the lines above"; fi
fi

# ---- install (only what changed)
CHANGED=0
install_file "$HERE/mm2_lag_exporter.py" "$DIR/mm2_lag_exporter.py" 755
# settings file: ask before replacing a live one (it may hold hand edits the inventory lacks)
CONFIRM=replace install_file "$NEW_ENV" "$ENVF" 600
install_file "$BUILD_DIR/systemd/$UNIT" "/etc/systemd/system/$UNIT" 644
apply_service "$UNIT" "$CHANGED"

# ---- health check
if [ "$DRY_RUN" = 1 ]; then
  echo "DRY-RUN: would check curl -s localhost:$PORT/metrics (mm2lag_up, mm2lag_end_offset)"
  finish "lag exporter ($PIPELINE, dry run)"
fi
log "health check: waiting up to 120 s for the first collection on :$PORT"
wait_metrics "http://localhost:$PORT/metrics" '^mm2lag_up' 120 \
  || die "no mm2lag_up on :$PORT/metrics after 120 s. Check: journalctl -u $UNIT -n 50"
M=$(curl -s --max-time 10 "http://localhost:$PORT/metrics")
grep '^mm2lag_up' <<<"$M"
if grep -qE '^mm2lag_up\{.*\} 0(\.0)?$' <<<"$M"; then warn "a cluster is not readable (mm2lag_up 0): journalctl -u $UNIT -n 50"; fi
N=$(grep -c '^mm2lag_end_offset' <<<"$M" || true)
if [ "${N:-0}" -gt 0 ]; then log "OK: $N end-offset series on :$PORT"
else warn "no mm2lag_end_offset series yet (large allow lists take one full cycle)"; fi
echo "Table view:  curl -s localhost:$PORT/table      Allow lists: curl -s localhost:$PORT/allowlist"
echo "(MSG/S, +INC and STATUS fill in after the 2nd cycle, ~$(envval MM2LAG_INTERVAL) s)"
finish "lag exporter ($PIPELINE)"
