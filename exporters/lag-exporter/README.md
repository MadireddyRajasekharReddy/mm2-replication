# mm2-lag-exporter (Prometheus :9405)

Exposes the columns of `scripts/mm2-partition-lag.sh` to Prometheus, per topic and partition.

| Table column | Metric |
|---|---|
| SRC_END / DST_END | `mm2lag_end_offset{side="src"/"dst",topic,partition}` |
| SRC_+INC / DST_+INC | `mm2lag_offset_increase{side,...}` (over the last 60 s cycle) |
| SRC_MSG/S / DST_MSG/S | `mm2lag_messages_per_second{side,...}` |
| SRC_LAST / DST_LAST | `mm2lag_last_message_timestamp_seconds{side,...}` |
| LAG (s) | `mm2lag_lag_seconds{topic,partition}` = src last ts minus dst last ts |
| STATUS | `mm2lag_status` (code) and `mm2lag_status_info{status="..."}` |

Plus `mm2lag_topic_max_lag_seconds`, `mm2lag_up{side}`, `mm2lag_errors_total`, `mm2lag_collect_duration_seconds`.

Status codes: 0 OK, 1 IDLE, 2 CATCHING UP, 3 LAGGING, 4 FALLING BEHIND, 5 STALLED, 6 NO DST MSG,
7 NO SRC MSG, 8 DST MISSING (partition not on target), 9 SRC MISSING, 10 FETCH ERROR, 11 NO TS
(topic not in MM2LAG_TS_TOPICS, so offsets only).

## Why Python stdlib
One long-running process keeps the previous offsets in memory (needed for +INC and MSG/S),
collects in a background thread and serves cached values, so scrapes are free. python3 is on
Amazon Linux already, so nothing new is installed. The node_exporter textfile approach would need
node_exporter on the host and a cron/state file for the deltas.

## Cost
* End offsets: one `kafka-get-offsets.sh` per cluster per cycle for all topics (regex), cheap.
* Timestamps: one `kafka-console-consumer.sh` JVM per *moving* partition per side per cycle,
  8 in parallel. Idle partitions reuse the cached timestamp. Keep `MM2LAG_TS_TOPICS` to the topics
  you care about. If the log says "cycle took Ns > interval", narrow it or raise `MM2LAG_PARALLEL`.

## Topic list from the MM2 allow lists (MM2LAG_TOPICS=mm2, default)
The exporter reports exactly the topics MM2 is told to copy. Every 10 min (MM2LAG_ALLOWLIST_REFRESH) it re-reads:
* `configtopic:<topic>`: dedicated MM2 stores each connector's config in `mm2-configs.<source alias>.internal`
  on the TARGET cluster. The exporter reads the latest `connector-MirrorSourceConnector` record and uses its
  `topics` / `topics.exclude` (MM2's own regex rules, full match). Default sources:
  `mm2-configs.source.internal` (main MM2) and `mm2-configs.logs.internal` (4-topic MM2). Works from any host.
* `file:<path>`: an MM2 .properties file (`<src>-><dst>.topics`, `.topics.exclude`, continued lines and `\\.`
  escapes handled). Fallback if the config topics can't be read.
If a source fails, its last good rules are kept; if none ever loaded, all topics are reported.
`curl -s localhost:9405/allowlist` shows the rules, plus source topics in NO allow list and allowed topics
missing on the target (also metrics `mm2lag_topic_not_in_allowlist`, `mm2lag_topic_missing_on_target`).

Check the config topic by hand:
```
/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server <target bootstrap> \
  --topic mm2-configs.source.internal --from-beginning --timeout-ms 15000 \
  --property print.key=true | grep '^connector-MirrorSourceConnector' | tail -1 | cut -c1-400
```

## Install (one host per pipeline: msk on the logs host, ec2 on the ec2 host)
`scripts/setup-all.sh --role msk-logs|ec2` installs it as its last step. On its own:
```
# on the host, from a checkout of this repo
cp inventory/inventory.env.example inventory/inventory.env   # fill in
sudo exporters/lag-exporter/install-mm2-lag-exporter.sh --pipeline msk --dry-run   # or: ec2
sudo exporters/lag-exporter/install-mm2-lag-exporter.sh --pipeline msk
curl -s localhost:9405/table          # same table as scripts/mm2-partition-lag.sh
curl -s localhost:9405/metrics | head
```
The installer renders the env file from the inventory, validates it (required settings, both
brokers reachable, Kafka CLI, python ≥ 3.7, port free), installs only changed files, restarts
the exporter only if something changed, and ends with a `/metrics` health check
(exit 0 OK, 2 warnings, other = failed). Safe to re-run.

One collection without systemd (prints the table and metrics):
`sudo env $(grep -v ^# build/exporters/lag-exporter/mm2-lag-exporter.env | xargs) python3 exporters/lag-exporter/mm2_lag_exporter.py --once --twice`

Settings come from `inventory/inventory.env` (`MM2LAG_MSK_*`, `MM2LAG_EC2_*`, brokers, port) and
the env templates here. Change them there and re-run the installer: it diffs, backs up and
replaces `/etc/mm2-lag-exporter.env` (hand edits on the host do not survive a re-run).
Examples (inventory):
```
MM2LAG_MSK_TOPICS=all
MM2LAG_MSK_TS_TOPICS=app.logs.topic-b,<other heavy topic>
```
Logs: `journalctl -u mm2-lag-exporter -f`

## Prometheus / Grafana
* Scrape jobs: `prometheus/scrape-configs.yml.tmpl`.
* Dashboards: import all three from `grafana/dashboards/` with `grafana/import-dashboards.sh`
  (see `docs/MONITORING.md` §4). The lag exporter's metrics (`mm2lag_*`) feed the topic report
  (`mm2-topic-report`) and the partitions page (`mm2-partitions`). Keep the uids: the
  click-through links use them.
  - Topic report: health tiles (JMX exporters up, lag exporters up, topics MM2 reports / does not
    report, topics missing on target) and one row per topic on source or target, from the MM2 JMX
    exporter (:9404) plus the :9405 columns where collected. STATUS codes: `docs/MONITORING.md` §4.
    For "MM2 not reporting" to cover every topic, set `MM2LAG_TOPICS=all` in the lag exporter.
  - Click a topic name: the partitions dashboard opens with `$topic` set and shows
    every partition of it (JMX latency, record age, rate, records lag, ETA, plus the :9405 SRC/DST/TS columns).

Metric names come from the JMX rules in exporters/jmx/mm2-standalone.yml (check with
`curl -s localhost:9404/metrics | grep -E '^mm2_(source|consumer)_' | cut -d'{' -f1 | sort -u`):
`mm2_source_replication_latency_ms_avg/_max`, `mm2_source_record_age_ms_avg`, `mm2_source_record_rate`,
`mm2_source_byte_rate`, `mm2_source_record_count`, `mm2_consumer_records_lag`.
The consumer's `topic` label may have '.' replaced by '_' (Kafka client behaviour); the queries match either form.

PromQL alternative for rates over any window: `rate(mm2lag_end_offset{side="src"}[5m])`,
`increase(mm2lag_end_offset{side="dst"}[10m])`.
