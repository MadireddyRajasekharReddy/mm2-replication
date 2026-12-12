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
scripts/          render.sh, install-mm2.sh, mm2-config-check.py, mm2-topic-escape.sh,
                  mm2-health.sh, mm2-partition-lag.sh
tests/            mm2-dashboard-tests.yml (promtool tests for the dashboard queries)
docs/             TUNING.md, PROBLEMS-AND-FIXES.md, MONITORING.md, RUNBOOK.md
```

Files ending in `.tmpl` contain `${VARS}`. `scripts/render.sh` fills them from
`inventory/inventory.env` and writes the result to `build/` (git-ignored).

## Quick start

```bash
git clone <this repo> && cd mm2-replication
cp inventory/inventory.env.example inventory/inventory.env    # check the values
scripts/render.sh                                              # -> build/

# validate an allow list (optionally against the real source topic list)
python3 scripts/mm2-config-check.py build/mm2/msk-main/mm2.properties
/opt/kafka/bin/kafka-topics.sh --bootstrap-server <src> --list > /tmp/src-topics.txt
python3 scripts/mm2-config-check.py build/mm2/ec2/mm2.properties --source-topics /tmp/src-topics.txt

# deploy an MM2 config on its host (shows diff, backs up, does NOT restart unless --restart)
sudo scripts/install-mm2.sh msk-main
# exporters
sudo exporters/jmx/install-mm2-jmx-exporter.sh
sudo exporters/lag-exporter/install-mm2-lag-exporter.sh msk     # or ec2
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
