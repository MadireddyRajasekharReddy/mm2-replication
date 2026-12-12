# Migrating Kafka with MirrorMaker 2: plan, cutover, rollback

This guide moves applications from a **source** Kafka cluster to a **target** cluster using the
MM2 setup in this repo. It covers the whole migration, not only replication: what to prepare,
how to know a topic is ready, the cutover itself, how to check that nothing still writes to the
source, rollback, and fixes for the problems you are most likely to meet.

Tools used below:

| Tool | Purpose |
|---|---|
| `scripts/cutover-check.py` | per topic: still written on the source? fully copied? consumer groups moved? |
| Grafana dashboards (`MM2 Topic Report`, `MM2 Partitions`) | live replication status per topic / partition |
| `curl <lag-exporter-host>:9405/table` | per-partition lag in seconds, last-record times on both sides |
| `scripts/mm2-health.sh` | MM2 host check |
| Kafka CLI (`/opt/kafka/bin`) | inventory, offsets, consumer groups |

`K=/opt/kafka/bin`, `SRC=<source broker:port>`, `DST=<target broker:port>` in all commands.
For TLS/SASL clusters add `--command-config client.properties` to the Kafka CLI commands and
`--src-config / --dst-config` to `cutover-check.py`.

---

## Phase overview

```
 1 PLAN          inventory topics, groups, producers, consumers; pick the cutover order
 2 PREPARE       target cluster, network, ACLs, MM2 hosts, monitoring
 3 REPLICATE     MM2 copies everything continuously; offsets of consumer groups are synced
 4 VERIFY        per topic readiness checklist (section 5), dry-run the cutover on one topic
 5 CUT OVER      per application: consumers, then producers (section 6)
 6 WATCH         apps on the target, MM2 still running, source kept for rollback
 7 DECOMMISSION  remove topics from MM2, stop MM2, retire the source
```

Move **application by application** (or topic group by topic group), not the whole cluster at
once. MM2 keeps copying everything that has not moved yet.

---

## 1. Prerequisites

Tick every line before the first cutover.

**Network and access**
- [ ] MM2 hosts reach every broker of both clusters (`docs/KAFKA-INSTALL.md` section 4).
- [ ] Every application host reaches the target brokers (test from the app host itself:
      `$K/kafka-broker-api-versions.sh --bootstrap-server $DST | head -2`).
- [ ] Security groups / firewalls allow the target's listener port (9092 plaintext, 9094 TLS,
      9096 SASL/SCRAM, 9098 IAM on MSK).
- [ ] Credentials / certificates / IAM roles for every application exist on the target.
- [ ] ACLs (or IAM policies) on the target allow each app to read/write its topics and use its
      consumer group. MM2 here does **not** copy ACLs (`sync.topic.acls.enabled=false`).

**Target cluster**
- [ ] Same or newer Kafka version as the source; enough brokers, disk (source size × retention
      headroom) and throughput (peak MB/s of the source, see section 2).
- [ ] Broker limits at least as high as the source: `message.max.bytes`, `replica.fetch.max.bytes`,
      and on the MM2 producer `max.request.size` (already 10 MB in our templates).
- [ ] `auto.create.topics.enable=false` on the target (a typo'd topic name must fail, not be created).

**Applications**
- [ ] For every topic: who produces, who consumes, which consumer group ids (section 2).
- [ ] The bootstrap servers of every app can be changed by config (env var, config map, DNS name),
      and you know how to roll that change out and back.
- [ ] Consumers tolerate re-reading a few records (at-least-once). After the switch a consumer can
      re-read records it already processed on the source (section 8, problem 1).
- [ ] Owners and a contact per application are known for the cutover window.

**Replication and monitoring**
- [ ] MM2 runs for these topics and the topics are in its allow list (`scripts/mm2-config-check.py`).
- [ ] Dashboards and the lag exporter show the topics (`curl <host>:9405/allowlist`).
- [ ] Schema Registry: if you use one, `_schemas` is replicated (it is in the msk-main example
      list) and the apps' registry URL plan is decided.

---

## 2. Plan: inventory the source

Run on any host with the Kafka CLI. Save the output with the migration ticket.

```bash
# topics, partitions, configs
$K/kafka-topics.sh --bootstrap-server $SRC --describe --exclude-internal > topics-describe.txt
$K/kafka-topics.sh --bootstrap-server $SRC --list --exclude-internal     > topics.txt

# size per topic (bytes on disk, all brokers)
$K/kafka-log-dirs.sh --bootstrap-server $SRC --describe | grep '^{' | python3 -c '
import json,sys,collections; s=collections.Counter()
for b in json.load(sys.stdin)["brokers"]:
  for d in b["logDirs"]:
    for p in d["partitions"]: s[p["partition"].rsplit("-",1)[0]]+=p["size"]
for t,v in s.most_common(): print("%10.1f GB  %s"%(v/1e9,t))' > topic-sizes.txt

# consumer groups: who reads what, are they active, how far behind
$K/kafka-consumer-groups.sh --bootstrap-server $SRC --list > groups.txt
$K/kafka-consumer-groups.sh --bootstrap-server $SRC --describe --all-groups > groups-describe.txt

# which topics are written right now (60 s sample, offsets only, no data read)
python3 scripts/cutover-check.py --src $SRC --dst $DST --topic-regex '.*' --window 60 --no-timestamps
```

From this, build a table per application: topics it **produces**, topics it **consumes**, group
id(s), owner, cutover date. Mark special cases:

| Special case | Why it matters | What to do |
|---|---|---|
| Compacted topics (`cleanup.policy=compact`) | target must keep the latest value per key | MM2 copies all records; configs are synced; check `cleanup.policy` on the target |
| Transactional / exactly-once producers | MM2's consumer reads uncommitted data by default, so aborted records would be copied | add `source.consumer.isolation.level=read_committed` to the MM2 config |
| Keyed topics where order per key matters | ordering is per partition | same partition count on both sides (MM2 creates it so; never create the target topic by hand with fewer partitions) |
| Topics written by several apps | all writers must move before the topic is "done" | find all writers (section 7) |
| Kafka Streams apps | internal `-changelog` / `-repartition` topics | replicate them too, or let the app rebuild state on the target (slower start) |
| Very large backlogs | initial copy takes hours/days over a long link | start MM2 early; see docs/TUNING.md for throughput |

**Cutover order.** Two common patterns:

* **Consumers first (recommended, least downtime):** move the consumers of a topic to the
  target while producers still write to the source. MM2 keeps copying, so the consumers keep
  getting data (a few seconds later than before). Then move the producers with a short pause.
* **Producers and consumers together (simplest):** stop the app, wait until the topic is READY,
  switch the app's bootstrap servers, start it. Fine when a few minutes of downtime are acceptable.

Never let producers write to the **same topic on both clusters** at the same time while MM2
copies it: records from the two sides interleave on the target in an order no one chose.

---

## 3. Prepare the target and MM2

1. Install MM2 and the exporters on the MM2 hosts: main [README](../README.md) section 3.
2. Put every topic to migrate into the MM2 allow list; run `scripts/mm2-config-check.py` with
   `--source-topics` to see what is not covered.
3. Start MM2 and let it catch up. Watch the `MM2 Topic Report` dashboard until every topic is
   `OK` or `IDLE`.
4. Check that MM2 created the topics on the target with the same partition count and configs:

```bash
$K/kafka-topics.sh --bootstrap-server $DST --describe --topic <topic>
$K/kafka-configs.sh --bootstrap-server $DST --entity-type topics --entity-name <topic> --describe
```

---

## 4. Replicate and verify continuously

While MM2 runs, these must hold for at least a few days before cutting over:

* `MM2 Topic Report`: no topic in `MISSING ON TARGET`, `STALLED`, `CRITICAL` or `MM2 NOT REPORTING`.
* Lag exporter (`/table`): `LAG (s)` stays near 0 for the topics you will move, also at peak hours.
* `scripts/mm2-health.sh`: one MM2 JVM per unit, no ERROR lines except `remote.storage.enable`.
* Consumer group offsets appear on the target for every group to move:
  `python3 scripts/cutover-check.py ... --groups '<group-regex>' --no-timestamps` shows
  `offsets synced` in the TARGET column.

---

## 5. Is a topic ready for cutover? (checklist)

For each topic of the application you move:

| # | Check | How | Must be |
|---|---|---|---|
| 1 | Topic exists on the target with the same partition count | `cutover-check.py` (no `MISSING`) | yes |
| 2 | Topic configs match (retention, cleanup.policy, max.message.bytes) | `kafka-configs.sh --describe` on both | yes |
| 3 | Replication is current | lag exporter `LAG (s)`, `cutover-check.py` GAP | ≤ a few seconds |
| 4 | MM2 healthy | dashboards, `mm2-health.sh` | no errors |
| 5 | Consumer groups synced on the target | `cutover-check.py --groups` | `offsets synced` |
| 6 | All producers of the topic known | section 2 table, section 7 | yes |
| 7 | App can reach + authenticate to the target | test from the app host | yes |
| 8 | Rollback plan written | section 9 | yes |

Rehearse once with a low-risk topic/app, end to end, including rollback.

---

## 6. Cutover runbook (one application)

Write the times into the ticket as you go. `<T>` = topics of this app, `<G>` = its groups.

**T-1 day**
1. Run the readiness checklist (section 5). Freeze changes to these topics (no new partitions,
   no config changes) until the cutover is done.
2. `python3 scripts/cutover-check.py --src $SRC --dst $DST --topics <T> --groups '<G>' --window 60`
   should show every topic `SOURCE ACTIVE` (normal, producers still run) or `READY`, never
   `MISSING`, `NOT COPIED` or `MISMATCH`.

**Cutover, consumers first**

3. **Stop the consumers** on the source (scale to 0 / stop the service). All members must leave
   the group: `cutover-check.py` shows the group as `stopped` on the SOURCE side.
4. **Wait for the offset sync**: at least `sync.group.offsets.interval.seconds` +
   `emit.checkpoints.interval.seconds` (60 + 60 s in our configs; give it 3 minutes), then
   re-run `cutover-check.py --groups '<G>'`: the TARGET column must say `offsets synced`.
   `DST LAG` is how many records the group will read first on the target.
5. **Start the consumers on the target** (new bootstrap servers, **same group id**). Check the
   app's logs and `kafka-consumer-groups.sh --bootstrap-server $DST --describe --group <G>`:
   members present, lag going down.
6. Consumers now read what MM2 copies (a few seconds behind the source). Keep this state as long
   as you like.

**Cutover, producers**

7. **Stop the producers** writing to `<T>` on the source.
8. **Check that nothing writes any more** and the copy is complete:
   ```bash
   python3 scripts/cutover-check.py --src $SRC --dst $DST --topics <T> --window 60
   ```
   * `SOURCE ACTIVE` → something still writes: find it (section 7). Do not continue.
   * `COPYING` → MM2 is still writing the last records: run it again in a minute.
   * `NOT COPIED` → source idle but the target lacks the newest records: check MM2 (section 8).
   * every topic `READY` → continue.
9. **Start the producers on the target.** Check the app's logs for send errors and the target
   topic's offsets growing (`$K/kafka-get-offsets.sh --bootstrap-server $DST --topic <T>`).
10. Tell the app owner the cutover is done; watch error rates and consumer lag for an hour.

**Cutover, all at once** (short downtime): stop the whole app → step 8 → wait for `READY` and
`offsets synced` (step 4) → start the app with the target's bootstrap servers.

**Afterwards:** keep MM2 copying the topic (harmless: the source is idle) until you decide that
rollback is no longer needed (section 9). Then remove the topic from the MM2 allow list.

---

## 7. During cutover: is any topic still being written?

**Quick answer, all topics:**

```bash
python3 scripts/cutover-check.py --src $SRC --dst $DST --topic-regex '.*' --window 60 --no-timestamps
```

`SRC +REC` = records written on the source during the 60 s window. Anything above 0 is a writer
that has not moved. For one topic, per partition:

```bash
$K/kafka-get-offsets.sh --bootstrap-server $SRC --topic <topic>; sleep 30; \
$K/kafka-get-offsets.sh --bootstrap-server $SRC --topic <topic>
```

**Who is writing it?** Kafka does not record producer identities in the data, so combine:

1. **Watch the next records that arrive** (keys, headers and values usually reveal the app;
   `--offset latest` waits up to 60 s for a new record on that partition):
   ```bash
   $K/kafka-console-consumer.sh --bootstrap-server $SRC --topic <topic> --max-messages 5 \
     --offset latest --partition 0 --timeout-ms 60000 \
     --property print.timestamp=true --property print.key=true --property print.headers=true
   ```
2. **Broker metrics per topic:** on MSK enable enhanced monitoring `PER_TOPIC_PER_BROKER` and look
   at CloudWatch `MessagesInPerSec` / `BytesInPerSec` by topic and broker; self-managed brokers
   expose `kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec,topic=<topic>` over JMX.
   That shows *that* and *where* writes arrive, not who sends them.
3. **Connections to the source brokers:** on self-managed brokers
   `ss -tn state established '( sport = :9092 )'` lists client IPs; on MSK use VPC Flow Logs
   for the broker ENIs. Match IPs to app hosts.
4. **Make writes fail on purpose (strongest, but breaking):** if the source uses ACLs, deny
   `Write` on the topic. Any forgotten producer now gets an authorization error in its own logs:
   ```bash
   $K/kafka-acls.sh --bootstrap-server $SRC --add --deny-principal 'User:*' \
     --operation Write --topic <topic>
   # undo: same command with --remove
   ```
   On MSK with IAM auth, do the same with an IAM policy deny. Only do this after the app owners
   agree: it breaks whoever still writes.

**Consumers still on the source:** `cutover-check.py --groups '.*'` lists groups with `ACTIVE`
members on the SOURCE side. `kafka-consumer-groups.sh --describe --group <g>` shows their
`CLIENT-ID` and `HOST`.

---

## 8. Problems and fixes

| # | Symptom | Cause | Fix |
|---|---|---|---|
| 1 | After the switch, consumers re-process some records | MM2 translates offsets only at its offset-sync points (every `offset.lag.max`, default 100 records per partition), so the synced offset can be slightly behind the real one | expected (at-least-once). Make consumers idempotent; to shrink the gap set `offset.lag.max` lower (more sync traffic). Never set `auto.offset.reset=latest` as a "fix": that skips data |
| 2 | Group shows `NOT ON TARGET` / `partly synced` | group still active on the source, or active on the target (MM2 never overwrites a group with live members), or not matched by `source->target.groups`, or no checkpoint yet | stop all members on both sides, wait 3 min, check the groups regex and `emit.checkpoints.enabled=true` |
| 3 | Consumer on the target starts from the beginning or the end | group id changed, offsets not synced yet, or `auto.offset.reset` kicked in | same group id; wait for `offsets synced` before starting; if already wrong, reset the group explicitly (`kafka-consumer-groups.sh --reset-offsets --to-datetime ... --execute`, app stopped) |
| 4 | Topic `MISSING` on the target | not in the allow list, dot not escaped (`\\.`), excluded by `topics.exclude`, created after MM2's last refresh (5 min) | `mm2-config-check.py`, fix the template, `install-mm2.sh <role>`, restart MM2 |
| 5 | `SOURCE ACTIVE` though the app is stopped | another app or a forgotten instance writes | section 7 |
| 6 | `NOT COPIED` / `STALLED`: source idle, target behind | MM2 down, task failed, or that topic's task stuck | `scripts/mm2-health.sh`, `journalctl -u <MM2 unit>`, restart MM2 (RUNBOOK) |
| 7 | Replication slower than the source writes | one connection over a long link caps at ~1 MB/s when broker send buffers are small | more partitions on the source + more `tasks.max`, larger broker `socket.send.buffer.bytes` (docs/TUNING.md) |
| 8 | Huge fake backlog / CPU spike right after an MM2 restart | checkpoint tasks re-read the offset-syncs topic | wait 2-4 min (PROBLEMS #9); shorten its retention |
| 9 | Per-partition MM2 metrics missing after a restart | task reshuffle (PROBLEMS #8) | use the lag exporter / consumer metrics; restart MM2 again if needed |
| 10 | `RecordTooLargeException` in MM2 | record bigger than the producer's `max.request.size` or the target's `max.message.bytes` | raise both to at least the source's limit |
| 11 | Everything copied twice | two MM2s on the same topics | `mm2-health.sh`; the installers here refuse a second MM2 (PROBLEMS #1) |
| 12 | Aborted transactional records appear on the target | MM2 consumer reads uncommitted data | `source.consumer.isolation.level=read_committed` |
| 13 | App can't connect to the target | network path, port, TLS/SASL/IAM settings differ | test from the app host (section 1); compare client configs |
| 14 | Different record counts per partition on source and target | expected: MM2 started at a point in time and offsets differ between clusters | compare last-record timestamps (`cutover-check.py`), not offsets |

More MM2-specific incidents with full analysis: [PROBLEMS-AND-FIXES.md](PROBLEMS-AND-FIXES.md).

---

## 9. Rollback

Decide **before** the cutover how far back you can go:

| Where you are | Rollback |
|---|---|
| Only consumers moved | stop them on the target, start them on the source again. Their source offsets are where they stopped at step 3, so they re-read what they already processed on the target since then (at-least-once). |
| Producers moved too | data written only to the target is not on the source. Either accept that, or prepare reverse replication **before** the cutover: a second MM2 flow `target->source` for exactly these topics, started after the producers moved (never run both directions for the same topic with `IdentityReplicationPolicy` at the same time as writes on both sides). |

Keep the source cluster and its data untouched until the rollback window ends (for example
7 days), and keep MM2 copying the moved topics until then.

---

## 10. Decommission

When every application is on the target and the rollback window has passed:

1. `cutover-check.py --topic-regex '.*' --groups '.*' --no-timestamps`: no `SOURCE ACTIVE`
   topics, no group `ACTIVE` on the source.
2. Remove the topics from the MM2 allow lists; when nothing is left, stop and disable MM2
   (`systemctl disable --now <MM2 unit>`) and the exporters.
3. Delete MM2's internal topics on the target if no longer needed: `mm2-configs.*`, `mm2-offsets.*`,
   `mm2-status.*`, `mm2-offset-syncs.*`, `*.checkpoints.internal`, `heartbeats`.
4. Remove the MM2 targets from Prometheus and archive the dashboards.
5. Retire the source cluster (after a final backup if required).
