#!/bin/bash
# Install the Prometheus JMX exporter for MirrorMaker 2 (:9404). Same setup on every MM2 host.
# Run as root on the MM2 host from the repo root: sudo exporters/jmx/install-mm2-jmx-exporter.sh
# Does NOT restart MM2. Writes /opt/jmx/mm2-standalone.yml from exporters/jmx/mm2-standalone.yml.
set -euo pipefail
JAR=jmx_prometheus_httpserver-1.0.1.jar
DIR=/opt/jmx
[ "$(id -u)" = 0 ] || { echo "run as root"; exit 1; }

# detect the MM2 unit on this host
if systemctl cat mm2-logs.service >/dev/null 2>&1; then MM2_UNIT=mm2-logs.service; else MM2_UNIT=mm2.service; fi
systemctl cat "$MM2_UNIT" >/dev/null 2>&1 || { echo "unit $MM2_UNIT not found"; exit 1; }
PORT=$(systemctl cat "$MM2_UNIT" | grep -oE 'JMX_PORT=[0-9]+' | cut -d= -f2 | head -1)
PORT=${PORT:-9999}
echo "MM2 unit: $MM2_UNIT   JMX port: $PORT"

mkdir -p "$DIR"
if [ ! -s "$DIR/$JAR" ]; then
  curl -fL -o "$DIR/$JAR" "https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_httpserver/1.0.1/$JAR" \
    || { echo "download failed: copy $JAR from another MM2 host to $DIR and rerun"; exit 1; }
fi

[ -f "$DIR/mm2-standalone.yml" ] && cp "$DIR/mm2-standalone.yml" "$DIR/mm2-standalone.yml.bak.$(date +%F-%H%M)"
HERE=$(cd "$(dirname "$0")" && pwd)
sed "s/^hostPort: .*/hostPort: 127.0.0.1:$PORT/" "$HERE/mm2-standalone.yml" > "$DIR/mm2-standalone.yml"

cat > /etc/systemd/system/mm2-exporter.service <<EOF
[Unit]
Description=Prometheus JMX exporter for MirrorMaker 2 (port 9404)
After=$MM2_UNIT

[Service]
Type=simple
User=root
ExecStart=/usr/bin/java -Xms128m -Xmx256m -jar $DIR/$JAR 9404 $DIR/mm2-standalone.yml
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable mm2-exporter.service
systemctl restart mm2-exporter.service
echo "waiting 20s for first scrape..."; sleep 20
N=$(curl -s localhost:9404/metrics | grep -c '^mm2_' || true)
systemctl --no-pager --lines=0 status mm2-exporter.service | head -3
if [ "${N:-0}" -gt 0 ]; then echo "OK: $N mm2_ metric lines on :9404"
else echo "WARN: no mm2_ metrics yet. Check: journalctl -u mm2-exporter -n 50"; fi
