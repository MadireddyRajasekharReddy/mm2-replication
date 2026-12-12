# Runbook

All commands run on the MM2 host as root unless noted. `K=/opt/kafka/bin`.
Before and after any change: `sudo scripts/mm2-health.sh`.

## Add a topic to an allow list

1. `scripts/mm2-topic-escape.sh <topic> [...]` prints the escaped line(s).
2. Paste into the right `mm2/*/…properties.tmpl` (add `, \` to the line before; the last entry has no trailing comma).
3. `scripts/render.sh && python3 scripts/mm2-config-check.py build/mm2/<pipeline>/<file>`
4. Commit, then on the host: `sudo scripts/install-mm2.sh <pipeline> --restart`
5. Check within ~5 min: `$K/kafka-topics.sh --bootstrap-server <target> --describe --topic <topic>`
   and `curl -s localhost:9405/allowlist` (lag exporter re-reads every 10 min).

Do not add a logs topic to the main list (or the reverse): two MM2s copying one topic = duplicates.

## Change tasks.max

* logs: = total partitions of its 4 topics. Get them with
  `$K/kafka-topics.sh --bootstrap-server <source> --describe --topic <t> | grep -c Partition:`.
* main: ≤ ~8 per vCPU (32 on 4 vCPU). 40 overloaded the host.
* Edit, `install-mm2.sh <pipeline> --restart`, then watch load and
  `mm2_task_source_record_poll_rate` for 10 min. Expect the restart effects below.

## Add partitions to a hot topic (per-connection cap, PROBLEMS #3)

1. Confirm it's the cap: per-partition throughput flat at ~1 MB/s while records-lag grows.
2. Agree with the topic owner (key → partition mapping changes).
3. On the **source**: `$K/kafka-topics.sh --bootstrap-server <source> --alter --topic <t> --partitions <n>`
4. MM2 adds them on the target within `refresh.topics.interval.seconds` (300 s). Do not
   create them on the target by hand.
5. Raise `tasks.max` if this is the logs instance.

## Restart MM2 safely

* Check for a second MM2 JVM first (`mm2-health.sh`). Never start MM2 by hand while the
  systemd unit is active.
* Prefer a quiet time: for 2-4 min after a restart, checkpoint tasks re-read offset-syncs,
  CPU is high, and dashboards can show a large fake backlog (PROBLEMS #9).
* `systemctl restart mm2.service` (or `mm2-logs.service`), then
  `journalctl -u mm2.service -f | grep -E ' ERROR |WARN'`. `remote.storage.enable` errors are harmless.
* After a restart verify per-partition metrics came back:
  `curl -s localhost:9404/metrics | grep '^mm2_source_record_count' | grep -o 'topic="[^"]*"' | sort -u | wc -l`
  vs the number of listed topics with traffic (PROBLEMS #8).

## Skip a backlog on purpose (log topics only)

Used once for logs (PROBLEMS #1). Point MM2 at a new offset store and start at latest:
`target.offset.storage.topic=mm2-offsets-v3.logs.internal`, `logs.consumer.auto.offset.reset=latest`.
Everything between the old position and "now" is not copied. Get agreement first.

## Monitoring broke

* Dashboard panels empty for many topics: PROBLEMS #8 (metrics dropped) or #11 (topic label).
* All numbers doubled: a target is scraped twice (PROBLEMS #10). Check Prometheus targets page.
* Host load very high: stray monitor scripts (PROBLEMS #4): `pgrep -fa 'mm2-partition-lag|mm2-lag-watch'`.
* Lag exporter: `journalctl -u mm2-lag-exporter -n 50`, `curl -s localhost:9405/table`.
* JMX exporter: `journalctl -u mm2-exporter -n 50`, `curl -s localhost:9404/metrics | grep jmx_scrape_error`.
