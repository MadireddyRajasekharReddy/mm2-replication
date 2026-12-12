#!/usr/bin/env bash
# install-mm2.sh - deploy an MM2 config (and optionally its systemd unit) on an MM2 host.
#
#   sudo scripts/install-mm2.sh <msk-main|msk-logs|ec2> [--unit] [--restart]
#
# Steps: render templates from inventory -> validate allow list -> show diff against the
# live file -> back up live file -> install. Without --restart MM2 is NOT restarted.
#   --unit     also install the systemd unit (+ heap drop-in) if it does not exist yet
#   --restart  restart the MM2 unit after installing (do it at a quiet time: checkpoint
#              tasks re-read mm2-offset-syncs after a restart, see docs/RUNBOOK.md)
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
P=${1:-}; shift || true
UNIT_TOO=0; RESTART=0
for a in "$@"; do case $a in --unit) UNIT_TOO=1 ;; --restart) RESTART=1 ;; *) echo "unknown arg $a"; exit 1 ;; esac; done
[ "$(id -u)" = 0 ] || { echo "run as root"; exit 1; }
. "$ROOT/inventory/inventory.env"
KH=${KAFKA_HOME:-/opt/kafka}

case $P in
  msk-main)   TMPL=mm2/msk-main/mm2.properties.tmpl;          CONF=mm2.properties;        UNIT=mm2.service;        DESC="MSK region A -> MSK region B" ;;
  msk-logs) TMPL=mm2/msk-logs/mm2-logs.properties.tmpl; CONF=mm2-logs.properties; UNIT=mm2-logs.service; DESC="logs: high-volume topics MSK region A -> region B" ;;
  ec2)  TMPL=mm2/ec2/mm2.properties.tmpl;         CONF=mm2.properties;        UNIT=mm2.service;        DESC="EC2 Kafka -> EC2 Kafka" ;;
  *) sed -n '2,10p' "$0"; exit 1 ;;
esac

"$ROOT/scripts/render.sh" "$TMPL" mm2/systemd/mm2.service.tmpl >/dev/null
NEW=$ROOT/build/${TMPL%.tmpl}
python3 "$ROOT/scripts/mm2-config-check.py" "$NEW"

LIVE=$KH/config/$CONF
if [ -f "$LIVE" ]; then
  echo "== diff live -> new"; diff -u "$LIVE" "$NEW" && { echo "no change"; } || true
  read -r -p "Install? [y/N] " y; [ "$y" = y ] || exit 0
  cp -p "$LIVE" "$LIVE.bak.$(date +%F-%H%M)"
fi
install -m 644 "$NEW" "$LIVE"; echo "installed $LIVE"

if [ $UNIT_TOO = 1 ] && [ ! -f /etc/systemd/system/$UNIT ]; then
  sed -e "s#@DESCRIPTION@#$DESC#" -e "s#@CONFIG@#$CONF#" "$ROOT/build/mm2/systemd/mm2.service" > /etc/systemd/system/$UNIT
  mkdir -p /etc/systemd/system/$UNIT.d
  install -m 644 "$ROOT/mm2/systemd/mm2.service.d/heap.conf" /etc/systemd/system/$UNIT.d/heap.conf
  systemctl daemon-reload; systemctl enable "$UNIT"; echo "installed unit $UNIT"
fi

if [ $RESTART = 1 ]; then
  N=$(pgrep -fc 'org.apache.kafka.connect.mirror.MirrorMaker' || true)
  [ "${N:-0}" -gt 1 ] && echo "WARN: $N MirrorMaker JVMs running - check for a duplicate manual run first (scripts/mm2-health.sh)"
  systemctl restart "$UNIT"; sleep 30
  systemctl --no-pager --lines=0 status "$UNIT" | head -3
  journalctl -u "$UNIT" --since "-1 min" | grep -E ' ERROR ' | grep -v remote.storage.enable | tail -5 || true
else
  echo "not restarted. To apply: systemctl restart $UNIT"
fi
