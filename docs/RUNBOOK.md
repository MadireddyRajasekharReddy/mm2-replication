# Runbook

All commands run on the MM2 host as root unless noted. `K=/opt/kafka/bin`.
Before and after any change: `sudo scripts/mm2-health.sh`.

> **Before any `--restart`:** an MM2 restart is not free. For ~2-4 min the checkpoint tasks
> replay the whole `mm2-offset-syncs.*.internal` topic: CPU spikes and the dashboards show a
> fake backlog of ~2M records that is not real (PROBLEMS #9). After the restart, per-partition
> `mm2_source_*` metrics can go missing for some topics (PROBLEMS #8). Restart at a quiet
> time and follow [Restart MM2 safely](#restart-mm2-safely).

## Set up a fresh host

1. Java 17, python3 ≥ 3.7 and network access from the host to both clusters. Kafka binaries in
   `KAFKA_HOME`: `sudo scripts/install-kafka.sh` (or `setup-all.sh --with-kafka`), see
   docs/KAFKA-INSTALL.md.
2. `cp inventory/inventory.env.example inventory/inventory.env` and fill in the real values.
   On a host that already runs MM2, set the role's `MM2_*_UNIT` and `MM2_*_CONF` to the unit and
   config file it runs now (`systemctl list-units --all | grep -i mm2`, `pgrep -af MirrorMaker`).
   The installers stop if another MM2 unit or JVM is set up on the host, so a wrong name cannot
   start a second MM2 next to the live one (PROBLEMS #1).
3. Dry run (changes nothing; shows every file it would write):
   `sudo scripts/setup-all.sh --role <msk-main|msk-logs|ec2> --dry-run`
4. Apply: `sudo scripts/setup-all.sh --role <role>`. It installs the MM2 config and unit, the
   JMX exporter (:9404) and, on the msk-logs and ec2 hosts, the lag exporter (:9405).
   No internet on the host: add `--jar /path/to/jmx_prometheus_httpserver-<version>.jar`.
5. MM2 is NOT started by step 4. Start it at a quiet time (see the note above):
   `sudo scripts/setup-all.sh --role <role> --restart` or `systemctl start <mm2 unit>`.
6. Re-run `sudo scripts/setup-all.sh --role <role>` once MM2 is up: the JMX exporter
   health check should now list `mm2_` metrics. Then add the host to Prometheus
   (`prometheus/scrape-configs.yml.tmpl`).

Result codes: 0 = OK, 2 = done with warnings (read them), anything else = failed; it stops at
the first failed step, and a re-run skips the finished ones as unchanged.

## Re-run or upgrade an exporter

* Change settings in `inventory/inventory.env` (or the templates), never in the live files on
  the host: a re-run shows the diff, keeps a `.bak.<timestamp>` copy and replaces them.
* `sudo exporters/lag-exporter/install-mm2-lag-exporter.sh --pipeline <msk|ec2>` or
  `sudo exporters/jmx/install-mm2-jmx-exporter.sh`: only changed files are installed and the
  exporter is restarted only if something changed. Exporter restarts do not touch MM2.
* New JMX exporter version: set `JMX_EXPORTER_VERSION` and `JMX_EXPORTER_SHA1` (from the
  `.jar.sha1` file next to the jar on Maven Central) together, then re-run.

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
  CPU is high, and dashboards can show a large fake backlog (~2M, PROBLEMS #9). Do not act on
  backlog or ETA panels until it settles. `install-mm2.sh --restart` / `setup-all.sh --restart`
  print this reminder and restart MM2 only (the exporters keep running).
* `systemctl restart <MM2 unit>` (the role's `MM2_*_UNIT`), then
  `journalctl -u <MM2 unit> -f | grep -E ' ERROR |WARN'`. `remote.storage.enable` errors are harmless.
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
