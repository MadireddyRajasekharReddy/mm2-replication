# MirrorMaker 2: source → target replication + monitoring

Everything needed to install, run and watch Kafka MirrorMaker 2 (MM2):

* **Kafka binaries** install script (MM2 runs from them, no broker needed)
* **MM2 configs** (templates) and their **systemd** units
* **Prometheus JMX exporter** (:9404) and a **per-partition lag exporter** (:9405)
* **Prometheus** scrape jobs and alerts, **Grafana** dashboards
* helper **scripts** (one-command setup, health check, config check, live lag table)
* a **migration guide** and **cutover check** for moving applications from the source cluster
  to the target: prerequisites, readiness, cutover steps, rollback, fixes for common problems
* **docs**: why every setting has its value, every incident so far, runbook

**First time?** Follow [docs/QUICKSTART.md](docs/QUICKSTART.md): copy-paste steps with what you
should see after each one. **Migrating applications?** Read [docs/MIGRATION.md](docs/MIGRATION.md).

All hostnames, IPs and topic names in this repo are placeholders. Real values go only into
`inventory/inventory.env`, which is git-ignored.

---

## Contents

1. [How it fits together](#1-how-it-fits-together)
2. [Repository layout](#2-repository-layout)
3. [Install, step by step](#3-install-step-by-step)
4. [Exporters](#4-exporters)
5. [Prometheus and Grafana](#5-prometheus-and-grafana)
6. [Script reference](#6-script-reference)
7. [Day-to-day operations](#7-day-to-day-operations)
8. [Migration and cutover](#8-migration-and-cutover)
9. [Docs](#9-docs)
10. [Security](#10-security)

---

## 1. How it fits together

```
                    ~200 ms RTT
 AWS MSK region A   ───────────────►  AWS MSK region B          pipeline "msk"
 (source)             MM2 main  (approved business topics)      role msk-main  (MM2_MAIN_HOST)
                      MM2 logs  (high-volume log topics)        role msk-logs  (MM2_LOGS_HOST)

 EC2 Kafka (src)    ───────────────►  EC2 Kafka (dst)           pipeline "ec2"
                      MM2 ec2   (~1,500-name allow list)        role ec2       (MM2_EC2_HOST)
```

* Each MM2 instance runs on its own host (4 vCPU, 15 GB, Kafka 3.9.x, 8 GB heap) in
  **dedicated mode** (`connect-mirror-maker.sh <file>.properties`) as a systemd service.
* Topic names stay identical on the target (`IdentityReplicationPolicy`).
* Each host also runs the JMX exporter. The lag exporter runs once per pipeline.

| Port | What | Runs on |
|---|---|---|
| 9999 | MM2's own JMX (localhost only) | every MM2 host |
| 9404 | Prometheus JMX exporter, `mm2-exporter.service` | every MM2 host |
| 9405 | per-partition lag exporter, `mm2-lag-exporter.service` | msk-logs host (pipeline msk), ec2 host |

## 2. Repository layout

```
inventory/
  inventory.env.example    EVERY host, port, name and version: copy to inventory.env and fill in
examples/
  mm2.properties.example   a complete, commented MM2 config to read or start from
mm2/
  msk-main/                mm2.properties.tmpl        main MSK instance (approved topics)
  msk-logs/                mm2-logs.properties.tmpl   dedicated instance, high-volume log topics
  ec2/                     mm2.properties.tmpl        EC2 Kafka instance
  systemd/                 mm2.service.tmpl, mm2.service.d/heap.conf
exporters/
  jmx/                     mm2-standalone.yml (JMX → Prometheus rules), install script, example unit
  lag-exporter/            mm2_lag_exporter.py, env templates, install script, README
prometheus/                scrape-configs.yml.tmpl, pipeline-relabel.yml.tmpl, alerts/mm2-alerts.yml
grafana/                   dashboards/*.json, provisioning/, import-dashboards.sh, export-dashboards.sh
scripts/                   setup-all.sh, install-kafka.sh, install-mm2.sh, render.sh, mm2-health.sh,
                           cutover-check.py, mm2-config-check.py, mm2-topic-escape.sh, mm2-partition-lag.sh,
                           lib/common.sh (shared by the install scripts)
tests/                     mm2-dashboard-tests.yml (promtool tests for the dashboard queries)
docs/                      QUICKSTART, KAFKA-INSTALL, MIGRATION, TUNING, PROBLEMS-AND-FIXES, MONITORING, RUNBOOK
```

Files ending in `.tmpl` contain `${VARS}`. The install scripts fill them from
`inventory/inventory.env` (via `scripts/render.sh`) into `build/` (git-ignored) and install
the result. You never edit a live file on a host: change the inventory or the template and
re-run the installer.

## 3. Install, step by step

Do this on each MM2 host, as root, from a checkout of this repo.

### 3.1 Prerequisites

Java 17, python3 ≥ 3.7, `curl`, `tar`, `ss`, systemd, and network access from the host to
every broker of both clusters. Packages and checks: [docs/KAFKA-INSTALL.md](docs/KAFKA-INSTALL.md).

```bash
git clone <this repo> && cd mm2-replication
```

### 3.2 Fill in the inventory

```bash
cp inventory/inventory.env.example inventory/inventory.env
vi inventory/inventory.env
```

| Keys | What |
|---|---|
| `SOURCE_BOOTSTRAP`, `TARGET_BOOTSTRAP`, `SOURCE_ONE_BROKER`, `TARGET_ONE_BROKER` | brokers of the msk pipeline |
| `EC2_SRC_BOOTSTRAP`, `EC2_DST_BOOTSTRAP`, `EC2_*_ONE_BROKER` | brokers of the ec2 pipeline |
| `MM2_MAIN_HOST`, `MM2_LOGS_HOST`, `MM2_EC2_HOST` | the MM2 hosts (Prometheus targets) |
| `MM2_{MAIN,LOGS,EC2}_UNIT`, `MM2_{MAIN,LOGS,EC2}_CONF` | systemd unit and config file name of each role. **On a host that already runs MM2 these must be the names it runs now** (`systemctl list-units --all \| grep -i mm2`, `pgrep -af MirrorMaker`) |
| `KAFKA_HOME`, `KAFKA_VERSION`, `KAFKA_SCALA_VERSION`, `KAFKA_SHA512` | where Kafka lives, which release to install |
| `JAVA_BIN`, `MM2_JMX_PORT`, `JMX_EXPORTER_PORT`, `LAG_EXPORTER_PORT` | Java and ports |
| `JMX_EXPORTER_VERSION`, `JMX_EXPORTER_SHA1` | JMX exporter jar and its checksum |
| `MM2LAG_MSK_*`, `MM2LAG_EC2_*` | which topics the lag exporter reports |
| `PROMETHEUS_URL`, `GRAFANA_URL`, `GRAFANA_DS_UID` | scrape config and dashboard import |

Then put your real topic allow lists into the `mm2/*/*.tmpl` files (the lists there are
examples). Each entry is a full-match regex with every dot written as `\\.`:

```bash
scripts/mm2-topic-escape.sh my.new.topic      # prints:  my\\.new\\.topic
```

New to MM2 settings? Read [examples/mm2.properties.example](examples/mm2.properties.example)
first: the same settings, explained one block at a time.

### 3.3 Pick the role of this host

| Role | MM2 instance | Lag exporter on this host |
|---|---|---|
| `msk-main` | main MSK instance, `mm2/msk-main/` | no |
| `msk-logs` | high-volume logs instance, `mm2/msk-logs/` | yes, pipeline msk |
| `ec2` | EC2 instance, `mm2/ec2/` | yes, pipeline ec2 |

### 3.4 Dry run, then apply

```bash
sudo scripts/setup-all.sh --role msk-logs --dry-run          # checks + every diff, changes nothing
sudo scripts/setup-all.sh --role msk-logs --with-kafka       # fresh host: installs Kafka too
sudo scripts/setup-all.sh --role msk-logs                    # host that already has Kafka
```

`setup-all.sh` runs these steps in order and stops at the first failure:

| Step | Script | Result |
|---|---|---|
| 1 preflight | (built in) | inventory complete, tools present, every template renders |
| only with `--with-kafka` | `scripts/install-kafka.sh` | Kafka in `/opt/kafka_<scala>-<version>`, `KAFKA_HOME` links to it |
| 2 MM2 | `scripts/install-mm2.sh <role> --unit` | config in `$KAFKA_HOME/config/`, systemd unit + heap drop-in, enabled |
| 3 JMX exporter | `exporters/jmx/install-mm2-jmx-exporter.sh` | `mm2-exporter.service` on :9404 |
| 4 lag exporter | `exporters/lag-exporter/install-mm2-lag-exporter.sh` | `mm2-lag-exporter.service` on :9405 (msk-logs, ec2 only) |

It ends with a summary per step. Exit code 0 = OK, 2 = done with warnings (read them), other = failed.
Without a terminal (CI, `ssh host cmd`) add `--yes`, because it asks before writing MM2 files.

### 3.5 Start MM2

MM2 is **never** started or restarted unless you ask. Read the warning in
[docs/RUNBOOK.md](docs/RUNBOOK.md#restart-mm2-safely) first (a restart replays the offset-syncs
topic: 2-4 min of high CPU and a fake ~2M backlog on the dashboards), then at a quiet time:

```bash
sudo scripts/setup-all.sh --role msk-logs --restart
# or: sudo systemctl start <MM2 unit>
```

### 3.6 Check

```bash
sudo scripts/setup-all.sh --role msk-logs        # re-run: all "unchanged", the JMX step now lists mm2_ metrics
sudo scripts/mm2-health.sh                       # duplicate MM2, load, errors, exporter ports
curl -s localhost:9404/metrics | grep -c '^mm2_' # more than 0
curl -s localhost:9405/table                     # lag table (msk-logs / ec2 host)
```

### What every install script guarantees

* **Settings only from the inventory.** A hand-edited live file is shown as a diff, backed up
  (`<file>.bak.<timestamp>`) and replaced. MM2 configs and units, and
  `/etc/mm2-lag-exporter.env`, are only replaced (and, for MM2, created) after you answer `y`,
  or with `--yes`.
* **Checks first:** allow list, brokers reachable, Kafka CLI, Java, jar/tarball checksums, ports.
* **Safe to re-run:** unchanged files are left alone; a service restarts only if one of its
  files changed or it was not running.
* **No duplicate MM2:** the MM2 installer stops if another MM2 unit (enabled or running) or a
  MirrorMaker JVM with a different config already exists on the host
  ([PROBLEMS #1](docs/PROBLEMS-AND-FIXES.md)).
* **Health check at the end** (`/metrics` on 9404 / 9405).
* `--dry-run` everywhere: shows what would change, changes nothing.

## 4. Exporters

### 4.1 JMX exporter (:9404), every MM2 host

The standalone `jmx_prometheus_httpserver` runs as its own JVM (`mm2-exporter.service`), reads
MM2's JMX port `127.0.0.1:MM2_JMX_PORT` and turns the MBeans into `mm2_*` metrics using the
rules in `exporters/jmx/mm2-standalone.yml`. Installing or updating it does not restart MM2.

```bash
sudo exporters/jmx/install-mm2-jmx-exporter.sh --dry-run
sudo exporters/jmx/install-mm2-jmx-exporter.sh [--unit <MM2 unit>]     # downloads from Maven Central
sudo exporters/jmx/install-mm2-jmx-exporter.sh --jar /path/to/jmx_prometheus_httpserver-1.0.1.jar   # offline
curl -s localhost:9404/metrics | grep -E '^jmx_scrape_error|^mm2_' | head
```

* The jar is always checked against `JMX_EXPORTER_SHA1`. New version: change
  `JMX_EXPORTER_VERSION` and `JMX_EXPORTER_SHA1` together (from the `.jar.sha1` file next to the
  jar on Maven Central) and re-run. It must be the **httpserver** jar, not the javaagent one.
* `jmx_scrape_error 1` means it cannot reach MM2's JMX port (MM2 down, or `MM2_JMX_PORT` wrong).
* Metric names and label quirks (dotted vs underscored topic labels): [docs/MONITORING.md](docs/MONITORING.md).

### 4.2 Lag exporter (:9405), one host per pipeline

`exporters/lag-exporter/mm2_lag_exporter.py` (Python standard library only) compares source and
target directly with the Kafka CLI: end offsets, msg/s and the timestamp of the last message on
both sides, per partition, for the topics in MM2's allow lists. Lag = source last-message time
minus target last-message time.

```bash
sudo exporters/lag-exporter/install-mm2-lag-exporter.sh --pipeline msk --dry-run   # or ec2
sudo exporters/lag-exporter/install-mm2-lag-exporter.sh --pipeline msk [--yes]
curl -s localhost:9405/table        # human-readable table
curl -s localhost:9405/allowlist    # which allow lists were loaded, topics missing on the target
curl -s localhost:9405/metrics | grep '^mm2lag_up'
```

* Settings: `MM2LAG_MSK_*` / `MM2LAG_EC2_*` in the inventory, rendered into
  `/etc/mm2-lag-exporter.env`. Timestamps are costly: keep `MM2LAG_*_TS_TOPICS` short.
* Full reference (metrics, status codes, cost, allow-list sources):
  [exporters/lag-exporter/README.md](exporters/lag-exporter/README.md).

## 5. Prometheus and Grafana

**Prometheus.** Render and paste the jobs:

```bash
scripts/render.sh prometheus/scrape-configs.yml.tmpl
cat build/prometheus/scrape-configs.yml      # paste under scrape_configs:, then reload Prometheus
```

Scrape every :9404 target in exactly one job (a target in two jobs doubles every number,
PROBLEMS #10). Alerts: add `prometheus/alerts/mm2-alerts.yml` to `rule_files`.

**Grafana.** Three dashboards that link to each other by uid:

| Dashboard | uid | Shows |
|---|---|---|
| MM2 Replication | `mm2-replication` | overview: throughput, tasks, errors, JVM, catch-up ETA |
| MM2 Topic Report | `mm2-topic-report` | one row per topic with a STATUS; click a topic for its partitions |
| MM2 Partitions | `mm2-partitions` | every partition of one topic |

```bash
GRAFANA_TOKEN=<service-account token> grafana/import-dashboards.sh               # skips existing ones
GRAFANA_TOKEN=<token> grafana/import-dashboards.sh --overwrite --folder-uid <uid> # replace
GRAFANA_TOKEN=<token> grafana/export-dashboards.sh                               # after UI edits, then commit
```

The JSON uses the datasource placeholder `PROMETHEUS_DS_UID`; the import script replaces it
with `GRAFANA_DS_UID`. Query tests: `promtool test rules tests/mm2-dashboard-tests.yml`.

## 6. Script reference

Install scripts: run as root; `--dry-run` changes nothing; exit 0 OK, 2 warnings, other failed;
`--help` prints the usage.

| Script | What it does | Usage |
|---|---|---|
| `scripts/setup-all.sh` | one host end to end (section 3) | `--role msk-main\|msk-logs\|ec2 [--dry-run] [--with-kafka [--kafka-tgz F]] [--restart] [--yes] [--jar F]` |
| `scripts/install-kafka.sh` | Kafka binaries into `KAFKA_HOME` (SHA-512 checked) | `[--tgz FILE] [--dry-run]` |
| `scripts/install-mm2.sh` | one MM2 config (+ unit); restarts only on request | `<role> [--unit] [--restart] [--yes] [--dry-run]` |
| `exporters/jmx/install-mm2-jmx-exporter.sh` | JMX exporter :9404 | `[--unit <MM2 unit>] [--jar FILE] [--dry-run]` |
| `exporters/lag-exporter/install-mm2-lag-exporter.sh` | lag exporter :9405 | `--pipeline msk\|ec2 [--yes] [--dry-run]` |
| `scripts/render.sh` | fill templates from the inventory into `build/` | `[file.tmpl ...]` (no args = all) |
| `scripts/mm2-config-check.py` | validate an allow list (unescaped dots, duplicates, bad regexes); with a topic list, which source topics are not copied | `<file>.properties [--source-topics list.txt]` |
| `scripts/mm2-topic-escape.sh` | topic names to allow-list lines | `topic [topic ...]` |
| `scripts/cutover-check.py` | read-only, per topic: still written on the source? fully copied to the target? consumer groups moved and synced? Verdict READY / SOURCE ACTIVE / COPYING / NOT COPIED / MISSING | `--src S --dst D (--mm2-config F \| --topics a,b \| --topic-regex R) [--window 60] [--groups R] [--no-timestamps] [--json F]` |
| `scripts/mm2-health.sh` | read-only host check: duplicate MM2, stray monitors, load, errors, exporters | `sudo scripts/mm2-health.sh` |
| `scripts/mm2-partition-lag.sh` | live per-partition lag table in the terminal (**one copy at a time**) | `-t topic1,topic2 [-i 300] [-P 4] [-1]` |
| `grafana/import-dashboards.sh` | push dashboards to Grafana | `[--overwrite] [--folder-uid UID] [file.json ...]` |
| `grafana/export-dashboards.sh` | pull dashboards from Grafana into the repo | (no options) |

Example: check an allow list against the real source topics before deploying.

```bash
scripts/render.sh mm2/ec2/mm2.properties.tmpl
/opt/kafka/bin/kafka-topics.sh --bootstrap-server <src broker> --list > /tmp/src-topics.txt
python3 scripts/mm2-config-check.py build/mm2/ec2/mm2.properties --source-topics /tmp/src-topics.txt
```

## 7. Day-to-day operations

Step-by-step procedures are in [docs/RUNBOOK.md](docs/RUNBOOK.md):

* add a topic to an allow list (edit the template, `install-mm2.sh <role>`, restart)
* change `tasks.max`, add partitions on the source
* restart MM2 safely, and what to check afterwards
* re-run or upgrade an exporter; upgrade Kafka ([docs/KAFKA-INSTALL.md](docs/KAFKA-INSTALL.md#upgrading-kafka))

Rules that came from real incidents:

* Never run a second MM2 on the same topics (no manual `connect-mirror-maker.sh` next to the
  service). The installers refuse it and `scripts/mm2-health.sh` warns about it.
* One copy of `mm2-partition-lag.sh` at a time (five forgotten copies once pushed the load to 110).
* Do not put a logs topic into the main list or the reverse: two MM2s would copy it twice.

## 8. Migration and cutover

[docs/MIGRATION.md](docs/MIGRATION.md) is the full guide: prerequisites checklist, inventory of
topics/producers/consumers, readiness checklist per topic, the cutover runbook (consumers first,
then producers), how to find anything still writing to the source, rollback, decommission, and a
problems-and-fixes table.

The key tool during a cutover:

```bash
python3 scripts/cutover-check.py --src <source broker:9092> --dst <target broker:9092> \
    --topics app.events.orders,app.events.payments --groups 'billing|shipping' --window 60
```

```
VERDICT        TOPIC                PARTS      SRC +REC      DST +REC    GAP (s)  NOTE
SOURCE ACTIVE  app.events.payments      2            38            36          0
READY          app.events.orders        3             0             0          0

GROUP          SOURCE      SRC LAG  TARGET           DST LAG
billing        stopped         200  offsets synced       297
== RESULT: NOT READY (see the rows above)
```

`SRC +REC` > 0 means something still writes to that topic on the source. `READY` = nothing
writes, and the target has the same newest record as the source. Exit code 0 only when every
topic is READY and no group is still active on the source.

## 9. Docs

| Doc | Contents |
|---|---|
| [docs/QUICKSTART.md](docs/QUICKSTART.md) | copy-paste setup of one MM2 host and its exporters, for first-timers |
| [docs/MIGRATION.md](docs/MIGRATION.md) | migrating applications: prerequisites, readiness, cutover, rollback, problems and fixes |
| [docs/KAFKA-INSTALL.md](docs/KAFKA-INSTALL.md) | host requirements, Kafka install (script or by hand), connectivity checks, upgrades |
| [examples/mm2.properties.example](examples/mm2.properties.example) | a complete, commented MM2 config |
| [docs/TUNING.md](docs/TUNING.md) | every non-default setting and why it has that value |
| [docs/PROBLEMS-AND-FIXES.md](docs/PROBLEMS-AND-FIXES.md) | every incident so far: cause, fix, status |
| [docs/MONITORING.md](docs/MONITORING.md) | metrics, exporters, dashboards, label quirks, alerts |
| [docs/RUNBOOK.md](docs/RUNBOOK.md) | procedures: add a topic, tasks.max, partitions, restart, exporters |
| [exporters/lag-exporter/README.md](exporters/lag-exporter/README.md) | lag exporter reference |

Notes before you deploy:

* `mm2/msk-logs/` and `mm2/systemd/mm2.service.tmpl` are generic: compare them with your running
  instance (the dry run shows the diff) before replacing anything.
* `prometheus/alerts/mm2-alerts.yml` is a proposal (`promtool check rules` passes).
* The comment about `connect-*` groups in `mm2/ec2/` contradicts its exclude list; see docs/TUNING.md.

## 10. Security

No credentials, hostnames, IPs or real topic names are stored here. Real values live only in
`inventory/inventory.env` (git-ignored). Grafana tokens are passed as environment variables.
Downloads (Kafka, JMX exporter) are checked against checksums from the inventory. Before pushing:

```bash
git grep -nE 'AKIA[0-9A-Z]{16}|aws_secret|password *=|sasl\.jaas|glsa_' || echo clean
git grep -nE '[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+' | grep -v '192\.0\.2\.'   # only RFC 5737 example IPs allowed
```
