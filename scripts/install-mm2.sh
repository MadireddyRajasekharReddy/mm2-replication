#!/usr/bin/env bash
# install-mm2.sh - deploy an MM2 config (and optionally its systemd unit) on an MM2 host.
#
#   sudo scripts/install-mm2.sh <msk-main|msk-logs|ec2> [--unit] [--restart] [--yes] [--dry-run]
#
# Steps: render the template from the inventory -> validate the allow list -> diff against the
# live file -> ask -> back up the live file -> install. Only changed files are touched.
#   --unit     also install/update the systemd unit and heap drop-in (diffed and asked like the config)
#   --restart  restart (or start) MM2 afterwards. Without it MM2 is NEVER restarted or started.
#              A restart replays the offset-syncs topic: read docs/RUNBOOK.md "Restart MM2 safely".
#   --yes      do not ask before replacing a changed file (for scripts/setup-all.sh)
#   --dry-run  render, validate and show the diffs; change nothing
# Exit: 0 OK, 2 done with warnings, other = failed.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
. "$ROOT/scripts/lib/common.sh"

usage() { sed -n '2,13p' "$0"; exit 1; }
P=${1:-}; [ $# -gt 0 ] && shift
UNIT_TOO=0 RESTART=0
for a in "$@"; do
  case $a in
    --unit) UNIT_TOO=1 ;; --restart) RESTART=1 ;; --yes) YES=1 ;; --dry-run) DRY_RUN=1 ;;
    *) echo "unknown argument: $a"; usage ;;
  esac
done
case $P in
  msk-main) TMPL=mm2/msk-main/mm2.properties.tmpl;      DESC="MSK region A -> MSK region B" ;;
  msk-logs) TMPL=mm2/msk-logs/mm2-logs.properties.tmpl; DESC="logs: high-volume topics MSK region A -> region B" ;;
  ec2)      TMPL=mm2/ec2/mm2.properties.tmpl;           DESC="EC2 Kafka -> EC2 Kafka" ;;
  *) usage ;;
esac

log "MM2 $P$([ "$DRY_RUN" = 1 ] && echo ' (DRY RUN)')"
need_root
load_inventory KAFKA_HOME MM2_JMX_PORT
case $P in
  msk-*) load_inventory SOURCE_BOOTSTRAP TARGET_BOOTSTRAP ;;
  ec2)   load_inventory EC2_SRC_BOOTSTRAP EC2_DST_BOOTSTRAP ;;
esac
role_names "$P"            # MM2_UNIT / MM2_CONF from the inventory (must match the live host)
UNIT=$MM2_UNIT CONF=$MM2_CONF
log "unit $UNIT, config $KAFKA_HOME/config/$CONF"
setup_build
[ -x "$PREFIX$KAFKA_HOME/bin/connect-mirror-maker.sh" ] \
  || fail_or_warn "$KAFKA_HOME/bin/connect-mirror-maker.sh not found: install Kafka (KAFKA_HOME in the inventory)"
# never set up a second MM2 next to a live one (another unit, or a manual run)
check_single_mm2 "$UNIT" "$KAFKA_HOME/config/$CONF"

# ---- render + validate
render "$TMPL" mm2/systemd/mm2.service.tmpl
NEW=$BUILD_DIR/${TMPL%.tmpl}
python3 "$ROOT/scripts/mm2-config-check.py" "$NEW" || die "allow-list check failed for $NEW"

# ---- install the config (diff, ask, backup)
CHANGED=0
CONFIRM=1 install_file "$NEW" "$KAFKA_HOME/config/$CONF" 644

# ---- unit + heap drop-in
if [ $UNIT_TOO = 1 ]; then
  sed -e "s#@DESCRIPTION@#$DESC#" -e "s#@CONFIG@#$CONF#" "$BUILD_DIR/mm2/systemd/mm2.service" > "$BUILD_DIR/$UNIT"
  CONFIRM=1 install_file "$BUILD_DIR/$UNIT" "/etc/systemd/system/$UNIT" 644
  CONFIRM=1 install_file "$ROOT/mm2/systemd/mm2.service.d/heap.conf" "/etc/systemd/system/$UNIT.d/heap.conf" 644
  [ $CHANGED = 1 ] && run systemctl daemon-reload
  run systemctl enable -q "$UNIT"
elif [ ! -f "$PREFIX/etc/systemd/system/$UNIT" ]; then
  warn "unit $UNIT is not installed: re-run with --unit"
fi

# ---- restart only on request
if [ $RESTART = 1 ]; then
  echo "NOTE: for ~2-4 min after a restart the checkpoint tasks replay the offset-syncs topic: high CPU and"
  echo "      a fake backlog (~2M) on the dashboards. Afterwards check per-partition metrics came back."
  echo "      docs/RUNBOOK.md 'Restart MM2 safely', docs/PROBLEMS-AND-FIXES.md #8 and #9."
  run systemctl restart "$UNIT"
  if [ "$DRY_RUN" != 1 ]; then
    sleep 30
    systemctl --no-pager --lines=0 status "$UNIT" | head -3 || true
    is_active "$UNIT" || die "$UNIT is not active after the restart: journalctl -u $UNIT -n 100"
    journalctl -u "$UNIT" --since "-1 min" 2>/dev/null | grep -E ' ERROR ' | grep -v remote.storage.enable | tail -5 || true
  fi
elif ! is_active "$UNIT"; then
  warn "$UNIT is not running. Start it at a quiet time: systemctl start $UNIT (or re-run with --restart)"
elif [ $CHANGED = 1 ]; then
  log "not restarted. To apply: systemctl restart $UNIT (read docs/RUNBOOK.md 'Restart MM2 safely' first)"
fi
finish "MM2 $P"
