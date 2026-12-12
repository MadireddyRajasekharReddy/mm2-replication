#!/usr/bin/env bash
# setup-all.sh - set up (or re-check) one MM2 host end to end, in order:
#   1. preflight: inventory, tools, render every template, validate
#      (--with-kafka: Kafka binaries      scripts/install-kafka.sh)
#   2. MM2 config + systemd unit          scripts/install-mm2.sh <role> --unit
#   3. JMX exporter (:9404)               exporters/jmx/install-mm2-jmx-exporter.sh
#   4. lag exporter (:9405)               exporters/lag-exporter/install-mm2-lag-exporter.sh
#      (msk-logs host: pipeline msk, ec2 host: pipeline ec2, msk-main host: none)
#
#   sudo scripts/setup-all.sh --role msk-main|msk-logs|ec2 [--dry-run] [--restart] [--yes] [--jar FILE]
#                             [--with-kafka [--kafka-tgz FILE]]
#
#   --role     which MM2 instance this host runs (explicit on purpose: not guessed from the hostname)
#   --dry-run  run every step's validation and show every diff; change nothing, start nothing
#   --restart  also restart/start MM2 (step 2). Never done without it. Read docs/RUNBOOK.md first.
#   --yes      replace changed MM2 config/unit files without asking
#   --jar      offline JMX exporter jar (see install-mm2-jmx-exporter.sh --help)
#   --with-kafka   first install the Kafka binaries into KAFKA_HOME (fresh host; see
#                  scripts/install-kafka.sh). --kafka-tgz FILE: offline copy of the release.
#
# Safe to re-run: unchanged files are left alone and running services are not restarted.
# Stops at the first failed step. Exit: 0 OK, 2 done with warnings, 1 failed.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
. "$ROOT/scripts/lib/common.sh"

usage() { sed -n '2,22p' "$0"; exit 1; }
ROLE='' RESTART=0 JAR='' WITH_KAFKA=0 KTGZ=''
while [ $# -gt 0 ]; do
  case $1 in
    --role) ROLE=${2:-}; shift ;;
    --role=*) ROLE=${1#*=} ;;
    --dry-run) DRY_RUN=1 ;;
    --restart) RESTART=1 ;;
    --yes) YES=1 ;;
    --jar) JAR=${2:-}; shift ;;
    --jar=*) JAR=${1#*=} ;;
    --with-kafka) WITH_KAFKA=1 ;;
    --kafka-tgz) KTGZ=${2:-}; WITH_KAFKA=1; shift ;;
    --kafka-tgz=*) KTGZ=${1#*=}; WITH_KAFKA=1 ;;
    -h|--help) usage ;;
    *) echo "unknown argument: $1"; usage ;;
  esac
  shift
done
case $ROLE in
  msk-main) LAG= ;;
  msk-logs) LAG=msk ;;
  ec2)      LAG=ec2 ;;
  *) usage ;;
esac
export DRY_RUN YES

# ---- 1. preflight
log "setup-all: role $ROLE$([ "$DRY_RUN" = 1 ] && echo ' (DRY RUN: nothing will be changed)')"
need_root
load_inventory KAFKA_HOME MM2_JMX_PORT JMX_EXPORTER_PORT LAG_EXPORTER_PORT \
  JMX_EXPORTER_VERSION JMX_EXPORTER_SHA1 JAVA_BIN
role_names "$ROLE"    # MM2_UNIT / MM2_CONF: the unit and config names this host already uses
log "MM2 unit $MM2_UNIT, config $KAFKA_HOME/config/$MM2_CONF"
setup_build
for t in python3 curl sha1sum timeout; do have "$t" || die "$t not found"; done
have systemctl || fail_or_warn "systemctl not found (this needs a systemd host)"
mapfile -t TMPLS < <(cd "$ROOT" && find . -name '*.tmpl' -not -path './build/*' | sed 's#^\./##' | sort)
render "${TMPLS[@]}"
log "preflight OK: ${#TMPLS[@]} templates rendered into $BUILD_DIR"
PRE_WARN=$WARNED

# ---- steps (ids, then their names)
IDS=()
if [ $WITH_KAFKA = 1 ]; then IDS+=(kafka); fi
IDS+=(mm2 jmx)
if [ -n "$LAG" ]; then IDS+=(lag); fi
STEPS=()
for id in "${IDS[@]}"; do
  case $id in
    kafka) STEPS+=("Kafka binaries") ;;
    mm2)   STEPS+=("MM2 config ($ROLE)") ;;
    jmx)   STEPS+=("JMX exporter") ;;
    lag)   STEPS+=("lag exporter ($LAG)") ;;
  esac
done
step_cmd() {   # sets cmd=(...) for step id $1; run with bash so a lost +x bit does not matter
  case $1 in
    kafka) cmd=(bash "$ROOT/scripts/install-kafka.sh")
           if [ -n "$KTGZ" ]; then cmd+=(--tgz "$KTGZ"); fi ;;
    mm2)   cmd=(bash "$ROOT/scripts/install-mm2.sh" "$ROLE" --unit)
           if [ $RESTART = 1 ]; then cmd+=(--restart); fi ;;
    jmx)   cmd=(bash "$ROOT/exporters/jmx/install-mm2-jmx-exporter.sh" --unit "$MM2_UNIT")
           if [ -n "$JAR" ]; then cmd+=(--jar "$JAR"); fi ;;
    lag)   cmd=(bash "$ROOT/exporters/lag-exporter/install-mm2-lag-exporter.sh" --pipeline "$LAG") ;;
  esac
}
RESULTS=()
summary() {
  echo; log "summary (role $ROLE$([ "$DRY_RUN" = 1 ] && echo ', dry run'))"
  printf '   %-28s %s\n' "preflight" "$([ "$PRE_WARN" = 1 ] && echo warnings || echo OK)"
  local i; for i in "${!RESULTS[@]}"; do printf '   %-28s %s\n' "${STEPS[$i]}" "${RESULTS[$i]}"; done
}
rc_all=$PRE_WARN
for i in "${!STEPS[@]}"; do
  echo; log "step $((i + 2)): ${STEPS[$i]}"
  step_cmd "${IDS[$i]}"
  if "${cmd[@]}"; then rc=0; else rc=$?; fi
  case $rc in
    0) RESULTS+=("OK") ;;
    2) RESULTS+=("warnings (see above)"); rc_all=1 ;;
    *) RESULTS+=("FAILED (exit $rc)"); summary; die "step '${STEPS[$i]}' failed: fix it and re-run (finished steps are skipped as unchanged)" ;;
  esac
done
summary
if [ "$DRY_RUN" = 1 ]; then echo "Dry run: nothing was changed. Run again without --dry-run to apply."; fi
if [ $RESTART = 0 ] && [ "$DRY_RUN" != 1 ]; then echo "MM2 itself was not restarted (no --restart)."; fi
[ "$rc_all" = 0 ] && exit 0 || exit 2
