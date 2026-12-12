# MirrorMaker 2: source → target replication + monitoring

Everything needed to run and watch our Kafka MirrorMaker 2 (MM2) replication:
MM2 configs, systemd units, the Prometheus exporters, Prometheus scrape/alert config,
Grafana dashboards, helper scripts, and the reasons behind every setting.

## Pipelines

```
                    ~200 ms RTT
 AWS MSK region A   ───────────────►  AWS MSK region B          pipeline "msk"
 (source)             MM2 main  (approved business topics)      host MM2_MAIN_HOST
                      MM2 logs  (high-volume log topics)        host MM2_LOGS_HOST

 EC2 Kafka (src)    ───────────────►  EC2 Kafka (dst)           pipeline "ec2"
                      MM2 ec2   (~1,500-name allow list)        host MM2_EC2_HOST
```

All MM2 hosts run in the target region (4 vCPU, 15 GB, Kafka 3.9.x in `/opt/kafka`,
MM2 dedicated mode via `connect-mirror-maker.sh`, 8 GB heap). Topic names are kept
identical on the target (`IdentityReplicationPolicy`). All topic names, hostnames and
URLs in this repo are generic placeholders.

Monitoring on every MM2 host:

| Port | What | Where |
|---|---|---|
| 9999 | MM2 JMX (localhost only) | all MM2 hosts |
| 9404 | Prometheus JMX exporter (`mm2-exporter.service`) | all MM2 hosts |
| 9405 | Per-partition lag exporter (`mm2-lag-exporter.service`) | logs host (pipeline msk), ec2 host |

## Repository layout

```
inventory/        inventory.env.example: EVERY hostname/IP lives here (redact this one file)
mm2/
  msk-main/       mm2.properties.tmpl          main MSK instance (approved topics)
  msk-logs/       mm2-logs.properties.tmpl     dedicated instance, high-volume log topics
  ec2/      mm2.properties.tmpl          ec2 instance
  systemd/        mm2.service.tmpl, mm2.service.d/heap.conf
exporters/
  jmx/            mm2-standalone.yml (JMX rules), install script, unit file
  lag-exporter/   mm2_lag_exporter.py, env templates, install script, README
prometheus/       scrape-configs.yml.tmpl, pipeline-relabel.yml.tmpl, alerts/mm2-alerts.yml
grafana/          dashboards/*.json, provisioning/, import-dashboards.sh, export-dashboards.sh
scripts/          setup-all.sh (one host end to end), install-mm2.sh, render.sh,
                  mm2-config-check.py, mm2-topic-escape.sh, mm2-health.sh, mm2-partition-lag.sh,
                  lib/common.sh (shared by the install scripts)
tests/            mm2-dashboard-tests.yml (promtool tests for the dashboard queries)
docs/             TUNING.md, PROBLEMS-AND-FIXES.md, MONITORING.md, RUNBOOK.md
```

Files ending in `.tmpl` contain `${VARS}`. `scripts/render.sh` fills them from
`inventory/inventory.env` and writes the result to `build/` (git-ignored).

## Quick start

On each MM2 host (needs Kafka in `KAFKA_HOME`, java, python3 ≥ 3.7, systemd):

```bash
git clone <this repo> && cd mm2-replication
cp inventory/inventory.env.example inventory/inventory.env    # fill in the real values
#   incl. MM2_*_UNIT / MM2_*_CONF = the unit and config each host already runs

# role = which MM2 instance this host runs: msk-main | msk-logs | ec2
sudo scripts/setup-all.sh --role msk-logs --dry-run    # validate + show every diff, change nothing
sudo scripts/setup-all.sh --role msk-logs              # apply (asks before replacing a changed MM2 config)
sudo scripts/setup-all.sh --role msk-logs --restart    # also (re)start MM2: read docs/RUNBOOK.md first
```

`setup-all.sh` runs, in order: preflight (inventory, tools, render every template) →
`scripts/install-mm2.sh <role> --unit` → `exporters/jmx/install-mm2-jmx-exporter.sh` →
`exporters/lag-exporter/install-mm2-lag-exporter.sh` (msk-logs host: pipeline msk, ec2 host:
pipeline ec2, msk-main host: none). It stops at the first failed step and prints a summary.

All install scripts:
* read every host, port and topic setting from `inventory/inventory.env` (the inventory wins:
  a hand-edited live file is shown as a diff, backed up and replaced; MM2 configs and units and
  `/etc/mm2-lag-exporter.env` are only replaced or created after you confirm, or with `--yes`);
* validate before installing (allow list, brokers reachable, Kafka CLI, java, jar checksum, ports);
* are safe to re-run: unchanged files are left alone and running services are not restarted;
* end with a health check (`curl localhost:9404/metrics`, `localhost:9405/metrics`);
* never restart or start MM2 without `--restart`, and refuse to set up MM2 on a host where
  another MM2 unit or JVM is already set up (no duplicate MM2s);
* exit 0 = OK, 2 = done with warnings, anything else = failed.

The JMX exporter jar is downloaded from Maven Central and checked against `JMX_EXPORTER_SHA1`.
Hosts without internet: copy `jmx_prometheus_httpserver-<version>.jar` there and pass
`--jar /path/to/it` (same checksum check; the javaagent jar does not work with this setup).

The steps can also run one by one:

```bash
scripts/render.sh                                              # all templates -> build/
python3 scripts/mm2-config-check.py build/mm2/msk-main/mm2.properties
/opt/kafka/bin/kafka-topics.sh --bootstrap-server <src> --list > /tmp/src-topics.txt
python3 scripts/mm2-config-check.py build/mm2/ec2/mm2.properties --source-topics /tmp/src-topics.txt

sudo scripts/install-mm2.sh msk-main [--unit] [--restart] [--yes] [--dry-run]
sudo exporters/jmx/install-mm2-jmx-exporter.sh [--unit mm2.service] [--jar FILE] [--dry-run]
sudo exporters/lag-exporter/install-mm2-lag-exporter.sh --pipeline msk [--yes] [--dry-run]   # or ec2
# dashboards (keeps uids; skips existing ones unless --overwrite)
GRAFANA_TOKEN=... grafana/import-dashboards.sh
# health check on any MM2 host
sudo scripts/mm2-health.sh
```

## Docs

* [docs/TUNING.md](docs/TUNING.md): every non-default setting and why it has that value.
* [docs/PROBLEMS-AND-FIXES.md](docs/PROBLEMS-AND-FIXES.md): every incident so far, cause, fix, status.
* [docs/MONITORING.md](docs/MONITORING.md): metrics, exporters, dashboards, label quirks, alerts.
* [docs/RUNBOOK.md](docs/RUNBOOK.md): add a topic, change tasks.max, add partitions, restart safely.

## Notes before you deploy

* Topic lists are short EXAMPLES; put your real allow lists in the `mm2/*` templates.
* `mm2/msk-logs/` and `mm2/systemd/mm2.service.tmpl` are generic templates: compare them with
  your running instance before replacing anything.
* `prometheus/alerts/mm2-alerts.yml` is a proposal (`promtool check rules` passes).
* The comment about `connect-*` groups in `mm2/ec2/` contradicts its exclude list;
  see docs/TUNING.md.

## Security

No credentials, hostnames, IPs or real topic names are stored here. Real values go only
into `inventory/inventory.env`, which is git-ignored. Grafana tokens are passed as
environment variables. Before pushing, run:

```bash
git grep -nE 'AKIA[0-9A-Z]{16}|aws_secret|password *=|sasl\.jaas|glsa_' || echo clean
git grep -nE '[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+' | grep -v '192\.0\.2\.'   # only RFC 5737 example IPs allowed
```
