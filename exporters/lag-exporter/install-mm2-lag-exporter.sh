#!/bin/bash
# Install mm2-lag-exporter (per-partition src/dst lag -> Prometheus on :9405).
# Run as root on ONE host per pipeline (msk: the logs host, ec2: the ec2 host).
# Needs python3 + Kafka CLI. Run scripts/render.sh first (renders the env file from inventory).
# Does NOT touch MM2 or the JMX exporter on :9404.
#
#   sudo exporters/lag-exporter/install-mm2-lag-exporter.sh [msk|ec2]
#
# Re-running keeps an existing /etc/mm2-lag-exporter.env (your topic settings).
set -euo pipefail
[ "$(id -u)" = 0 ] || { echo "run as root"; exit 1; }
HERE=$(cd "$(dirname "$0")" && pwd); ROOT=$(cd "$HERE/../.." && pwd)
SRC_PY=$HERE/mm2_lag_exporter.py
case ${1:-msk} in
  msk)       ENV_SRC=$ROOT/build/exporters/lag-exporter/mm2-lag-exporter.env ;;
  ec2) ENV_SRC=$ROOT/build/exporters/lag-exporter/mm2-lag-exporter.ec2.env ;;
  *) echo "usage: $0 [msk|ec2]"; exit 1 ;;
esac
DIR=/opt/mm2-lag-exporter
ENVF=/etc/mm2-lag-exporter.env
PORT=9405

command -v python3 >/dev/null || { echo "python3 not found (yum install -y python3)"; exit 1; }
python3 -c 'import sys; sys.exit(0 if sys.version_info >= (3,7) else 1)' \
  || { echo "python3 >= 3.7 needed, found $(python3 -V)"; exit 1; }
[ -s "$SRC_PY" ] || { echo "exporter not found: $SRC_PY"; exit 1; }
[ -x /opt/kafka/bin/kafka-get-offsets.sh ] || echo "WARN: /opt/kafka/bin/kafka-get-offsets.sh missing; set MM2LAG_KAFKA_BIN in $ENVF"
if ss -ltn 2>/dev/null | grep -q ":$PORT " && ! systemctl is-active -q mm2-lag-exporter; then
  echo "port $PORT already in use by something else:"; ss -ltnp | grep ":$PORT "; exit 1
fi

mkdir -p "$DIR"
install -m 755 "$SRC_PY" "$DIR/mm2_lag_exporter.py"
python3 -m py_compile "$DIR/mm2_lag_exporter.py"

if [ ! -f "$ENVF" ]; then
  [ -s "$ENV_SRC" ] || { echo "env file not found: $ENV_SRC (run scripts/render.sh first)"; exit 1; }
  install -m 600 "$ENV_SRC" "$ENVF"; echo "wrote $ENVF from $ENV_SRC"
else
  echo "keeping existing $ENVF (diff against $ENV_SRC:)"; diff "$ENVF" "$ENV_SRC" || true
fi

cat > /etc/systemd/system/mm2-lag-exporter.service <<EOF
[Unit]
Description=MM2 per-partition lag exporter (Prometheus :$PORT)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=root
EnvironmentFile=$ENVF
Environment=PYTHONUNBUFFERED=1 TZ=${TZ:-UTC}
ExecStart=/usr/bin/env python3 $DIR/mm2_lag_exporter.py
Restart=always
RestartSec=10
Nice=5
MemoryMax=3G

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable mm2-lag-exporter.service
systemctl restart mm2-lag-exporter.service
echo "waiting up to 120s for the first collection..."
for i in $(seq 1 24); do
  sleep 5
  if curl -sf "localhost:$PORT/metrics" | grep -q '^mm2lag_up'; then break; fi
done
systemctl --no-pager --lines=0 status mm2-lag-exporter.service | head -3
N=$(curl -s "localhost:$PORT/metrics" | grep -c '^mm2lag_end_offset' || true)
if [ "${N:-0}" -gt 0 ]; then
  echo "OK: $N end-offset series on :$PORT"
  curl -s "localhost:$PORT/metrics" | grep '^mm2lag_up'
  echo "Table view:   curl -s localhost:$PORT/table"
  echo "Allow lists:  curl -s localhost:$PORT/allowlist"
  echo "(MSG/S, +INC and STATUS fill in after the 2nd cycle, ~${MM2LAG_INTERVAL:-60}s)"
else
  echo "WARN: no data yet. Check: journalctl -u mm2-lag-exporter -n 50"
fi
