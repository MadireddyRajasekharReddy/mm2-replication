# Monitoring

```
MM2 JVM ──JMX 127.0.0.1:9999──► jmx_prometheus_httpserver :9404 ─┐
Kafka CLI (get-offsets, last msg) ► mm2_lag_exporter.py   :9405 ─┼─► Prometheus ─► Grafana
node_exporter (if present)                                :9100 ─┘
```

## 1. JMX exporter (:9404) - all MM2 hosts

`exporters/jmx/mm2-standalone.yml`, unit `mm2-exporter.service` (separate small JVM, 256 MB).
Installed by `exporters/jmx/install-mm2-jmx-exporter.sh` (detects the MM2 unit and its JMX port).

| Metric | Labels | Meaning |
|---|---|---|
| `mm2_source_record_rate`, `_record_count`, `_byte_rate` | topic (dotted), partition, target | records/bytes MM2 wrote |
| `mm2_source_replication_latency_ms_avg/_max` | same | produce time on source → write on target |
| `mm2_source_record_age_ms_avg` | same | age of records when MM2 read them |
| `mm2_consumer_records_lag` | topic (**underscored**), partition, client_id | records MM2 is behind on the source |
| `mm2_consumer_bytes_consumed_rate` | client_id | read throughput per task |
| `mm2_task_source_record_poll_rate/_write_rate` | connector, task | per task |
| `mm2_task_total_record_errors/_failures` | connector, task | errors |
| `mm2_worker_connector_*_task_count` | connector | running/failed tasks |
| `mm2_producer_*` | client_id | target producer |
| `mm2_checkpoint_*` | group, topic, partition | offset translation |
| `mm2_jvm_heap_used_bytes`, `mm2_jvm_gc_*` | | JVM |

Known quirks:
* Records-lag topic label uses `_` instead of `.` (PROBLEMS #11). Filter with `topic=~"<dotted>"`.
* `mm2_source_*` can disappear for some topics after a task reshuffle (PROBLEMS #8).
  `mm2_consumer_records_lag` does not, so use it as the "is MM2 working on this topic" signal.
* The live series carry no `pipeline` label unless Prometheus adds one
  (`prometheus/scrape-configs.yml.tmpl` or `pipeline-relabel.yml.tmpl`).

Check: `curl -s localhost:9404/metrics | grep -E '^mm2_(source|consumer)_' | cut -d'{' -f1 | sort | uniq -c`

## 2. Lag exporter (:9405) - one per pipeline

`exporters/lag-exporter/` (Python 3 stdlib). Compares **source vs target** directly using
Kafka CLI, so it works even when MM2 itself is broken: end offsets for all allowed topics
(one call per cluster), last-message timestamps for chosen topics, presence of each topic
on both sides vs the MM2 allow list. Details: `exporters/lag-exporter/README.md`.

Key metrics: `mm2lag_end_offset{side}`, `mm2lag_messages_per_second{side}`,
`mm2lag_lag_seconds`, `mm2lag_status`, `mm2lag_topic_state` (0 ok, 1 both sides not
allowed, 2 source only + allowed = MISSING ON TARGET, 3 source only not allowed, 4 target
only), `mm2lag_topic_partitions{side}`, `mm2lag_up{side}`. All carry `pipeline`.

Why not compare offsets across clusters: MM2 started at different points (and logs at
`latest`), so source and target offsets differ. Lag in time = source last-record timestamp
minus target last-record timestamp (MM2 copies record timestamps unchanged).

## 3. Prometheus

`prometheus/scrape-configs.yml.tmpl`: one job per JMX host (scrape each target ONCE,
PROBLEMS #10) and one lag-exporter job. Alerts: `prometheus/alerts/mm2-alerts.yml`
(proposed; `promtool check rules` passes).

## 4. Grafana dashboards (`grafana/dashboards/`)

| File | uid | Title | Notes |
|---|---|---|---|
| mm2-replication.json | `mm2-replication` | MM2 Replication | overview: throughput, tasks, errors, JVM, per-pipeline |
| mm2-topic-report.json | `mm2-topic-report` | MM2 Topic Report | one row per topic with STATUS; click → partitions |
| mm2-partitions.json | `mm2-partitions` | MM2 Partitions | every partition of the chosen topic |
| mm2-lag-topics.json | `mm2-lag-topics` | MM2 topic report (source → target) | first version, kept separate; links to mm2-lag-partitions |
| mm2-lag-partitions.json | `mm2-lag-partitions` | MM2 partitions of a topic | drill-down for the above |

The three `mm2-replication/-topic-report/-partitions` dashboards are the main ones. **Keep their
uids**: they link to each other by uid. Their datasource uid is the placeholder
`PROMETHEUS_DS_UID`; `grafana/import-dashboards.sh` replaces it with `GRAFANA_DS_UID` from the inventory.

STATUS codes in the topic report: 10 SRC ONLY MISSING ON TARGET, 9 MM2 NOT REPORTING
(source has traffic, no MM2 metric), 8 STALLED (5 min source > 0, target 0), 7 CRITICAL
(records lag > 100k), 6 LAGGING (> 10k), 5 TARGET ONLY, 4 NOT IN ALLOW LIST,
3 SRC ONLY NOT IN ALLOW LIST, 1 IDLE, 0 OK.

Dedupe rules used in every query: per-partition metrics `max by (topic, partition)`,
worker/producer/task metrics `max by (instance, connector|client_id)`.

Deploy: `GRAFANA_TOKEN=... grafana/import-dashboards.sh` (skips existing unless
`--overwrite`), or file provisioning with `grafana/provisioning/mm2-dashboards.yaml`.
After editing in the UI: `grafana/export-dashboards.sh` and commit.

Tests: `promtool test rules tests/mm2-dashboard-tests.yml` runs the dashboard queries
against synthetic series (double scrape, underscore topics, missing metrics). Passes
with promtool 3.1.0.

## 5. Ad-hoc tools

* `scripts/mm2-health.sh`: one-shot host check (duplicate MM2, stray monitors, load,
  errors, exporter coverage).
* `scripts/mm2-partition-lag.sh`: live per-partition table in the terminal. One copy only.
