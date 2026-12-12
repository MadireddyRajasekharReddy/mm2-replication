# Quick start: set up an MM2 host and its monitoring (copy-paste guide)

For someone who has not done this before. Every step says what to type and what you should see.
If what you see is different, stop and look at "If something goes wrong" at the end.

You need: a Linux server (the MM2 host) with `sudo`, the hostnames of both Kafka clusters, and
about 30 minutes. Lines starting with `#` are comments; you don't type them.

---

### Step 1. Log in and get the repo

```bash
ssh <your user>@<mm2 host>
sudo dnf install -y git || sudo apt-get install -y git       # one of the two works
git clone <repo url> mm2-replication
cd mm2-replication
```

You should see: a folder listing when you type `ls` (README.md, scripts, exporters, ...).

### Step 2. Install the basics (Java, Python)

```bash
# Amazon Linux / RHEL:
sudo dnf install -y java-17-amazon-corretto-headless python3 curl tar iproute
# Ubuntu / Debian:
sudo apt-get update && sudo apt-get install -y openjdk-17-jre-headless python3 curl tar iproute2
java -version
```

You should see: `openjdk version "17...`.

### Step 3. Fill in the settings file (the "inventory")

```bash
cp inventory/inventory.env.example inventory/inventory.env
nano inventory/inventory.env
```

Replace every value that contains `example.internal` with the real host names you were given.
Save with `Ctrl+O`, `Enter`, then exit with `Ctrl+X`.

If this server **already runs MM2**, also check these two commands and copy what they show into
`MM2_..._UNIT` and `MM2_..._CONF` for this server's role:

```bash
systemctl list-units --all | grep -i mm2        # e.g. mm2.service
pgrep -af MirrorMaker | grep -o '[^ ]*\.properties$'   # e.g. /opt/kafka/config/mm2.properties -> mm2.properties
```

### Step 4. Know this server's role

Ask the owner, or use this table:

| This server runs... | role |
|---|---|
| the main MSK MM2 | `msk-main` |
| the MM2 for the big log topics | `msk-logs` |
| the MM2 between the EC2 Kafka clusters | `ec2` |

In the next steps, replace `<role>` with that word.

### Step 5. Practice run (changes nothing)

```bash
sudo scripts/setup-all.sh --role <role> --with-kafka --dry-run
```

You should see: a list of steps, lines starting with `DRY-RUN: would ...`, and at the end a
**summary** with `OK` or `warnings` per step. `ERROR` lines tell you exactly what is wrong
(for example a broker that cannot be reached). Fix that and run the command again.

### Step 6. Install for real

```bash
sudo scripts/setup-all.sh --role <role> --with-kafka
```

It asks `Create ...? [y/N]` or `Replace ...? [y/N]` before it writes MM2 files: type `y` and
`Enter`. If it shows a diff (lines with `-` and `+`) for a file that already exists, read it
first: `-` is what is on the server now, `+` is what it will become.

You should see at the end:

```
== summary (role <role>)
   preflight                    OK
   Kafka binaries               OK
   MM2 config (<role>)          OK
   JMX exporter                 OK           (or: warnings - fine if MM2 is not running yet)
   lag exporter (...)           OK           (only on msk-logs and ec2)
```

### Step 7. Start MM2 (only if it is not running yet)

Ask the owner first: starting or restarting MM2 causes a few minutes of high load.

```bash
sudo scripts/setup-all.sh --role <role> --restart
```

### Step 8. Check that everything works

```bash
sudo scripts/mm2-health.sh
curl -s localhost:9404/metrics | grep -c '^mm2_'     # a number bigger than 0
curl -s localhost:9405/table | head -20              # only on msk-logs and ec2 servers
```

You should see: `OK` lines in the health check, a number like `2450`, and a table of topics.

### Step 9. Tell the monitoring team

Send them this server's name, its role, and: "JMX exporter on port 9404, lag exporter on port
9405 (msk-logs/ec2 only)". They add it to Prometheus with `prometheus/scrape-configs.yml.tmpl`.
The dashboards are `MM2 Replication`, `MM2 Topic Report` and `MM2 Partitions` in Grafana.

---

## Running it again later

Safe at any time; it changes only what is different and never restarts MM2 by itself:

```bash
cd ~/mm2-replication && git pull
sudo scripts/setup-all.sh --role <role>
```

## If something goes wrong

| You see | Meaning | Do this |
|---|---|---|
| `ERROR: missing .../inventory.env` | step 3 not done | do step 3 |
| `inventory ...: empty or missing: X` | a setting is empty | fill in X in `inventory/inventory.env` |
| `cannot reach ... broker` | network / firewall | ask the network/cloud team to open the port from this server |
| `another MM2 is already set up on this host` | names in step 3 don't match this server | redo the two commands in step 3 and fix `MM2_..._UNIT` / `MM2_..._CONF` |
| `stdin is not a terminal: re-run with --yes` | run without a keyboard (script/automation) | add `--yes` |
| `sha1 ... expected` / `SHA-512 does not match` | download damaged or wrong version | run again; if it repeats, tell the owner |
| `port 9404 is used by something other than ...` | an old exporter is running | tell the owner; don't kill it yourself |
| `no mm2_ metrics yet` (warning) | MM2 not running yet | step 7, then step 8 |
| anything else | | copy the last 30 lines of the output and send them to the owner |
