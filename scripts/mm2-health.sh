#!/usr/bin/env bash
# mm2-health.sh - quick health check on an MM2 host. Read-only, safe to run any time.
#   sudo ./mm2-health.sh            # finds every systemd unit that runs connect-mirror-maker
# Checks the problems we actually hit (see docs/PROBLEMS-AND-FIXES.md):
#   #1 more than one MM2 JVM running on the host (duplicate run)
#   #4 stray background copies of the monitor scripts (load 110 incident)
#   #8 per-partition mm2_source_* metrics missing for some topics after task reshuffle
#   plus load vs CPUs, recent ERRORs, exporter ports
set -uo pipefail
TZ=${TZ:-UTC}; export TZ
JMX_PORT_EXP=${JMX_EXPORTER_PORT:-9404}
LAG_PORT=${LAG_EXPORTER_PORT:-9405}
warn() { printf '  \033[33mWARN\033[0m %s\n' "$*"; }
ok()   { printf '  OK   %s\n' "$*"; }

echo "== $(hostname) $(date '+%F %T %Z')"

echo "== MM2 processes"
# every loaded unit whose ExecStart runs connect-mirror-maker (whatever it is called)
UNITS=$(for u in $(systemctl list-units --type=service --all --no-legend --plain 2>/dev/null | awk '{print $1}'); do
  systemctl cat "$u" 2>/dev/null | grep -c connect-mirror-maker >/dev/null && echo "$u"; done || true)
for u in $UNITS; do printf '  %-22s %s\n' "$u" "$(systemctl is-active "$u")"; done
N=$(pgrep -fc 'org.apache.kafka.connect.mirror.MirrorMaker' || true)
NU=0; for u in $UNITS; do systemctl is-active -q "$u" && NU=$((NU + 1)); done   # active units only
if [ "${N:-0}" -gt "${NU:-0}" ]; then
  warn "$N MirrorMaker JVMs but $NU systemd unit(s): a manual/duplicate run is active:"
  pgrep -fa 'org.apache.kafka.connect.mirror.MirrorMaker' | cut -c1-200 | sed 's/^/       /'
else ok "$N MirrorMaker JVM(s) for $NU unit(s)"; fi

echo "== Stray monitor scripts (should be 0 or 1 each)"
for s in mm2-partition-lag.sh mm2-lag-watch.sh; do
  c=$(pgrep -fc "$s" || true)
  if [ "${c:-0}" -gt 1 ]; then warn "$c copies of $s running (kill all but one):"; pgrep -fa "$s" | sed 's/^/       /'
  else ok "$s: ${c:-0}"; fi
done

echo "== Load"
CPUS=$(nproc); L1=$(cut -d' ' -f1 /proc/loadavg)
if awk "BEGIN{exit !($L1 > $CPUS*2)}"; then warn "load $L1 on $CPUS CPUs"; else ok "load $L1 on $CPUS CPUs"; fi
free -g | awk '/Mem:/{printf "  mem  used %sG / %sG\n",$3,$2}'

echo "== Errors in the last 15 min"
for u in $UNITS; do
  e=$(journalctl -u "$u" --since "-15 min" 2>/dev/null | grep -c ' ERROR ' || true)
  ra=$(journalctl -u "$u" --since "-15 min" 2>/dev/null | grep -c 'remote.storage.enable' || true)
  if [ "${e:-0}" -gt 0 ]; then warn "$u: $e ERROR lines ($ra of them are the harmless remote.storage.enable config-sync)"; else ok "$u: no ERROR lines"; fi
done

echo "== JMX exporter :$JMX_PORT_EXP"
M=$(curl -s --max-time 10 "localhost:$JMX_PORT_EXP/metrics" || true)
if [ -z "$M" ]; then warn "no response on :$JMX_PORT_EXP"; else
  ok "$(echo "$M" | grep -c '^mm2_') mm2_ series"
  TS=$(echo "$M" | grep '^mm2_source_record_count' | grep -o 'topic="[^"]*"' | sort -u | wc -l)
  TC=$(echo "$M" | grep '^mm2_consumer_records_lag{' | grep -o 'topic="[^"]*"' | sort -u | wc -l)
  echo "  topics with mm2_source_* metrics: $TS   topics with consumer records-lag: $TC"
  [ "$TS" -lt "$TC" ] && warn "fewer source-metric topics than consumer topics: per-partition MM2 metrics were dropped after a task reshuffle (KAFKA-19168). Restart MM2 at a quiet time if the dashboard needs them."
fi

echo "== Lag exporter :$LAG_PORT (only on the hosts that run it)"
if curl -sf --max-time 10 "localhost:$LAG_PORT/healthz" >/dev/null 2>&1; then
  ok "$(curl -s "localhost:$LAG_PORT/metrics" | grep '^mm2lag_up' | head -2 | tr '\n' ' ')"
else echo "  (not running here)"; fi
