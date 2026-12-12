# Problems we hit and how they were solved

Topic names are replaced by generic labels (topic-a, topic-b, ...). "Verified" = confirmed
with commands/metrics on the real hosts. "Unverified" = reasoning or upstream docs only.

---

## 1. Two MM2 processes on the logs host - verified, fixed

**Symptom:** a 4-partition log topic (topic-b) lagged about 1 h and kept rising; one
partition was much worse than the rest.
**Cause:** an old `mm2-logs.service` and a manually started `connect-mirror-maker.sh` were
both running with the same aliases. They kept rebalancing tasks between each other and
neither made steady progress.
**Fix:** killed the manual run; only systemd runs MM2. `tasks.max` 20 → 24. Switched to a
new offset store (`target.offset.storage.topic=mm2-offsets-v2.logs.internal`) with
`auto.offset.reset=latest`, which deliberately skipped the backlog on the bad partition
(log data, agreed with the team). Partitions of the topic were also increased.
**Prevent:** `scripts/mm2-health.sh` warns when MirrorMaker JVMs > systemd units.
`scripts/install-mm2.sh --restart` warns before restarting if a second JVM exists.

## 2. Hot topics stuck at ~1 MB/s per partition - verified, partly fixed

See #3 for the root cause. topic-a: 1 partition, ~14 KB messages, ~325 msg/s ≈ 4.6 MB/s
produced, but MM2 could copy only ~1 MB/s, so lag grew to ~2.5 h.
**Fix:** partitions on the source 1 → 16 (MM2 created them on the target within one
refresh); logs-instance `tasks.max` 24 → 36 (one per partition). All 16 partitions
replicate; the old partition-0 backlog (~870K records) drained at ~5K/min.
**Note:** adding partitions changes which partition a key goes to. Fine for logs; check
with the owning team first on a topic where per-key ordering matters.
**Open:** a 10-partition topic on the main instance (topic-x) has two partitions lagging
for the same reason; proposed 10 → 20 partitions.

## 3. Cross-region per-connection cap ~1 MB/s - verified (root cause), fix pending

**Proof:** the source MSK cluster configuration sets `socket.send.buffer.bytes=102400`.
Linux doubles it (~200 KB). RTT source ↔ target region 184-217 ms.
200 KB / 0.2 s ≈ 1 MB/s. Measured 0.82 MB/s (consumer perf test, one consumer), 1.07 MB/s
from a single partition leader, 3.0 MB/s for a 4-partition topic spread over several leaders.
Client `receive.buffer.bytes=-1` cannot help: the **sender's** buffer is the limit.
**Options:**
1. Raise the source brokers' `socket.send.buffer.bytes` to 1-4 MB: new MSK configuration
   revision, rolling restart. Lifts the cap for every topic. Needs AWS write access.
2. More partitions spread over different leader brokers, plus enough MM2 tasks (what we
   did for topic-a). Per topic, no broker change.

## 4. Load 110 on an MM2 host - verified, fixed

**Cause:** 5 forgotten background copies of `mm2-partition-lag.sh`. Each cycle starts a
console-consumer JVM per partition per side, so 5 copies = dozens of JVMs at once.
The same day another host had 5 copies of an old lag-watch script, each running
`journalctl` over several days of logs on every loop.
**Fix:** killed all extra copies; load back to ~6 and ~4.
**Prevent:** run one copy, in the foreground or tmux, `-i 300 -P 4`; prefer the Prometheus
lag exporter (one process, cached). `mm2-health.sh` reports copies > 1.

## 5. tasks.max too high for the CPU - verified, fixed

The main instance went 24 → 40 tasks to speed up a lagging topic; the 4 vCPU host
saturated (compression, fetch decoding, checkpoint work) and total throughput did not
improve. Settled at **32**. More tasks cannot beat the per-connection cap (#3).

## 6. EC2 pipeline: new source topics silently not copied - verified, fixed

The ec2 allow list is a fixed list of names. New CDC table topics existed on the source
but not in the list, so MM2 ignored them.
**Fix:** added the missing names, restarted, they appeared on the target.
**Prevent:** `scripts/mm2-config-check.py --source-topics` lists source topics not covered.
The lag exporter's `/allowlist` and `mm2lag_topic_not_in_allowlist` show the same live.
**Open decision:** some other uncovered topics may be intentional exclusions; review them.

## 7. "remote.storage.enable" config-sync errors - harmless, optional fix (unverified)

MM2 `sync.topic.configs` tries to copy `remote.storage.enable` to the target MSK, which
rejects it, so an ERROR is logged every refresh. Replication is not affected.
**Optional fix:** add `remote\.storage\.enable` to `config.properties.exclude` (commented in
`mm2/msk-main/mm2.properties.tmpl`; it must repeat the default list). Not yet tested.

## 8. Per-partition MM2 metrics disappear after task reshuffle - verified, workaround

**Symptom:** dashboards showed "MM2 not reporting" for most topics. `:9404` had
`mm2_source_*` for only one topic; the JMX exporter config was fine (`jmx_scrape_error 0`).
After a restart, one topic reported only some of its partitions.
Journal: `The mbean of App info ... already exists, so skipping a new mbean creation`.
**Cause:** when tasks are reassigned, MM2 3.x registers per-partition metrics under names
that clash with the old task's, and the new ones are skipped. Upstream:
[KAFKA-19168](https://issues.apache.org/jira/browse/KAFKA-19168) /
[KIP-1184](https://cwiki.apache.org/confluence/display/KAFKA/KIP-1184%3A+Add+connector+name+and+task+index+tags+to+MirrorMaker+tasks%27+metrics)
(adds connector/task tags). No fix in 3.9.x as far as we know.
**Workaround:** a quiet-time MM2 restart restored most metrics. Dashboards should fall back
to `mm2_consumer_records_lag` (always present) when `mm2_source_*` is missing; alert
`MM2ReportingTopicsDropped` flags it.
**Status:** fallback panels proposed, not yet in the dashboards.

## 9. Restart → CPU spike and fake ~2M backlog - verified symptom, fix proposed

After every restart the checkpoint tasks re-read the whole `mm2-offset-syncs.*.internal`
topic (3-day retention) to rebuild their offset map; for ~200 s the host was busy with
consumer-group loading and the dashboard showed a ~2M "backlog" that was not real.
**Proposed fix:** shorten retention to 6 h on the existing topic:
```
kafka-topics.sh --bootstrap-server <target> --list | grep offset-syncs
kafka-configs.sh --bootstrap-server <target> --alter --entity-type topics \
  --entity-name <that topic> --add-config retention.ms=21600000
```
Trade-off: offset translation for a consumer group idle > 6 h becomes less precise.
Not applied yet.

## 10. Every number doubled in Grafana - verified, fixed

The logs host's `:9404` was scraped by two Prometheus jobs, so `sum()` panels showed 2x.
Fixed by scraping each target once; dashboards also use `max by (topic, partition)` for
per-partition metrics so a duplicate scrape can't double them again.

## 11. Topic filter matched nothing for records-lag - verified, fixed

The Kafka consumer reports `records-lag` with the topic's dots replaced by underscores
(`app_logs_topic-a`), while `mm2_source_*` uses dots. Dashboards use `topic=~"$topic"`
with the dotted name: in a regex `.` also matches `_`, so one filter matches both.

## 12. Fetch timeouts reading the source (initial setup) - verified, fixed

With the default 64 KB receive buffer and 30 s request timeout, large cross-region
fetches timed out. Fixed with `receive.buffer.bytes=-1` and `request.timeout.ms=120000`.

## 13. Not enough throughput with 6 tasks (initial setup) - verified, fixed

MM2 copied only about two thirds of what the source produced. Raised `tasks.max`, bigger
fetches, 512 KB lz4 batches (TUNING.md). The heaviest log topics moved to their own MM2
instance (logs).
