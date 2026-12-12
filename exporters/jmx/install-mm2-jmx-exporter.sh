#!/usr/bin/env bash
# Install the Prometheus JMX exporter for MirrorMaker 2 (:JMX_EXPORTER_PORT, 9404) on an MM2 host.
# Same setup on every MM2 host. Does NOT restart MM2.
#
#   sudo exporters/jmx/install-mm2-jmx-exporter.sh [--unit mm2.service] [--jar FILE] [--dry-run]
#
#   --unit  the MM2 unit this host runs (default: the one unit file that runs connect-mirror-maker;
#           scripts/setup-all.sh passes the role's MM2_*_UNIT from the inventory)
#   --jar   offline install: use this local copy of jmx_prometheus_httpserver-<version>.jar
#           instead of downloading it from Maven Central. Checked against JMX_EXPORTER_SHA1
#           either way. (It must be the httpserver jar: this runs as its own JVM with
#           `java -jar`; the javaagent jar does not work here and fails the checksum.)
#
# Steps: validate (inventory, java, jar checksum, port) -> render mm2-standalone.yml with MM2's
# JMX port -> install jar, config and unit (only what changed; diff + backup) -> restart only if
# something changed or it is not running -> health check on /metrics. Safe to re-run.
# Exit: 0 OK, 2 installed with warnings, other = failed.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
. "$ROOT/scripts/lib/common.sh"

usage() { sed -n '2,17p' "$0"; exit 1; }
MM2_UNIT='' LOCAL_JAR=''
while [ $# -gt 0 ]; do
  case $1 in
    --unit) MM2_UNIT=${2:-}; shift ;;
    --unit=*) MM2_UNIT=${1#*=} ;;
    --jar) LOCAL_JAR=${2:-}; shift ;;
    --jar=*) LOCAL_JAR=${1#*=} ;;
    --dry-run) DRY_RUN=1 ;;
    -h|--help) usage ;;
    *) echo "unknown argument: $1"; usage ;;
  esac
  shift
done

UNIT=mm2-exporter.service
DIR=/opt/jmx
log "JMX exporter$([ "$DRY_RUN" = 1 ] && echo ' (DRY RUN)')"
need_root
load_inventory JMX_EXPORTER_PORT MM2_JMX_PORT JMX_EXPORTER_VERSION JMX_EXPORTER_SHA1 JAVA_BIN
setup_build
PORT=$JMX_EXPORTER_PORT
JAR=jmx_prometheus_httpserver-$JMX_EXPORTER_VERSION.jar
URL=${JMX_EXPORTER_URL:-https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_httpserver/$JMX_EXPORTER_VERSION/$JAR}

# ---- MM2 unit + JMX port
if [ -z "$MM2_UNIT" ]; then
  mapfile -t FOUND < <(mm2_units)
  case ${#FOUND[@]} in
    1) MM2_UNIT=${FOUND[0]} ;;
    0) MM2_UNIT=mm2.service; warn "no MM2 unit found on this host: assuming $MM2_UNIT (pass --unit)" ;;
    *) die "several MM2 units on this host (${FOUND[*]}): pass --unit <the live one>" ;;
  esac
fi
if have systemctl && systemctl cat "$MM2_UNIT" >/dev/null 2>&1; then
  LIVE_JMX=$(systemctl cat "$MM2_UNIT" | grep -oE 'JMX_PORT=[0-9]+' | cut -d= -f2 | tail -1 || true)
  if [ -n "$LIVE_JMX" ] && [ "$LIVE_JMX" != "$MM2_JMX_PORT" ]; then
    warn "$MM2_UNIT runs with JMX_PORT=$LIVE_JMX but the inventory says MM2_JMX_PORT=$MM2_JMX_PORT: using the inventory value"
  fi
else
  warn "unit $MM2_UNIT not found (yet): install MM2 first (scripts/install-mm2.sh --unit)"
fi
log "MM2 unit: $MM2_UNIT   MM2 JMX port: $MM2_JMX_PORT   exporter port: $PORT"

# ---- java
if "$JAVA_BIN" -version >/dev/null 2>&1; then log "java: $("$JAVA_BIN" -version 2>&1 | head -1)"
else fail_or_warn "java not found at JAVA_BIN=$JAVA_BIN"; fi
port_owner_ok "$PORT" "$UNIT" || die "port $PORT is used by something other than $UNIT: $(ss -ltnp 2>/dev/null | grep ":$PORT " || true)"

# ---- jar: live copy, --jar file, or download; always checksum-verified
sha1_of() { sha1sum "$1" | cut -d' ' -f1; }
JAR_SRC=
if [ -f "$PREFIX$DIR/$JAR" ] && [ "$(sha1_of "$PREFIX$DIR/$JAR")" = "$JMX_EXPORTER_SHA1" ]; then
  log "unchanged: $DIR/$JAR (sha1 OK)"
elif [ -n "$LOCAL_JAR" ]; then
  [ -f "$LOCAL_JAR" ] || die "--jar $LOCAL_JAR: no such file"
  got=$(sha1_of "$LOCAL_JAR")
  [ "$got" = "$JMX_EXPORTER_SHA1" ] || die "--jar $LOCAL_JAR: sha1 $got, expected $JMX_EXPORTER_SHA1 ($JAR from Maven Central). Is it the httpserver jar (not the javaagent one) and version $JMX_EXPORTER_VERSION?"
  log "--jar $LOCAL_JAR: sha1 OK"
  JAR_SRC=$LOCAL_JAR
elif [ "$DRY_RUN" = 1 ]; then
  echo "DRY-RUN: would download $URL and check sha1 $JMX_EXPORTER_SHA1 (no internet on the host? use --jar)"
else
  JAR_SRC=$BUILD_DIR/$JAR
  curl -fsSL --max-time 120 -o "$JAR_SRC" "$URL" \
    || die "download failed: $URL. Offline host? Copy $JAR here and re-run with --jar /path/to/$JAR"
  got=$(sha1_of "$JAR_SRC")
  [ "$got" = "$JMX_EXPORTER_SHA1" ] || die "downloaded $JAR has sha1 $got, expected $JMX_EXPORTER_SHA1: not installing it"
  log "downloaded $JAR: sha1 OK"
fi

# ---- config + unit
mkdir -p "$BUILD_DIR/jmx" "$BUILD_DIR/systemd"
sed "s/^hostPort: .*/hostPort: 127.0.0.1:$MM2_JMX_PORT/" "$HERE/mm2-standalone.yml" > "$BUILD_DIR/jmx/mm2-standalone.yml"
grep -q "^hostPort: 127.0.0.1:$MM2_JMX_PORT\$" "$BUILD_DIR/jmx/mm2-standalone.yml" || die "mm2-standalone.yml has no hostPort line"
if python3 -c 'import yaml' 2>/dev/null; then
  python3 -c 'import sys, yaml; yaml.safe_load(open(sys.argv[1]))' "$BUILD_DIR/jmx/mm2-standalone.yml" || die "mm2-standalone.yml is not valid YAML"
fi
cat > "$BUILD_DIR/systemd/$UNIT" <<EOF
# Written by exporters/jmx/install-mm2-jmx-exporter.sh - re-run it instead of editing.
[Unit]
Description=Prometheus JMX exporter for MirrorMaker 2 (port $PORT)
After=$MM2_UNIT

[Service]
Type=simple
User=root
ExecStart=$JAVA_BIN -Xms128m -Xmx256m -jar $DIR/$JAR $PORT $DIR/mm2-standalone.yml
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF

# ---- install (only what changed)
CHANGED=0
[ -n "$JAR_SRC" ] && install_file "$JAR_SRC" "$DIR/$JAR" 644
install_file "$BUILD_DIR/jmx/mm2-standalone.yml" "$DIR/mm2-standalone.yml" 644
install_file "$BUILD_DIR/systemd/$UNIT" "/etc/systemd/system/$UNIT" 644
apply_service "$UNIT" "$CHANGED"
for old in "$PREFIX$DIR"/jmx_prometheus_httpserver-*.jar; do
  if [ -f "$old" ] && [ "${old##*/}" != "$JAR" ]; then log "old jar no longer used (safe to delete): ${old#"$PREFIX"}"; fi
done

# ---- health check
if [ "$DRY_RUN" = 1 ]; then
  echo "DRY-RUN: would check curl -s localhost:$PORT/metrics (jmx_scrape_error, mm2_*)"
  finish "JMX exporter (dry run)"
fi
log "health check: waiting up to 60 s for :$PORT/metrics"
wait_metrics "http://localhost:$PORT/metrics" '^jmx_' 60 \
  || die "no answer on :$PORT/metrics after 60 s. Check: journalctl -u $UNIT -n 50"
M=$(curl -s --max-time 10 "http://localhost:$PORT/metrics")
grep -qE '^jmx_scrape_error +1' <<<"$M" && warn "jmx_scrape_error 1: cannot read MM2's JMX port $MM2_JMX_PORT (is $MM2_UNIT running?)"
N=$(grep -c '^mm2_' <<<"$M" || true)
if [ "${N:-0}" -gt 0 ]; then log "OK: $N mm2_ metric lines on :$PORT"
else warn "exporter answers but has no mm2_ metrics yet: MM2 not running, or still starting"; fi
finish "JMX exporter"
