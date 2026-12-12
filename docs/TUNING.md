# MM2 tuning: every setting and why

Applies to Kafka 3.9.1 MM2 in dedicated mode. "Main" = msk-main, "logs" = msk-logs,
"ec2" = the EC2 pipeline. Default = Kafka/MM2 default.

## The one fact that drives most of this

MM2 runs in the target region and **reads** from the source region over a **~200 ms round trip**
(measured 184-217 ms). A TCP connection can move at most one window per round trip:

```
throughput per connection ≈ window / RTT
source MSK socket.send.buffer.bytes = 102400  →  Linux doubles it → ~200 KB window
200 KB / 0.2 s ≈ 1 MB/s per connection
```

Measured: 0.82 MB/s with a single consumer perf test, 1.07 MB/s from one
partition leader, 3.0 MB/s across a 4-partition topic (several leaders = several connections).
So **one partition led by one broker cannot go faster than ~1 MB/s**, whatever MM2 does.
Client settings below make sure MM2 is never the bottleneck. The real fixes for a hot
topic are more partitions (spread across brokers) or a bigger broker send buffer
(see PROBLEMS-AND-FIXES #3).

## Topics and naming

| Setting | Value | Default | Why |
|---|---|---|---|
| `clusters` | `source,target` (logs: `logs,target`) | none | Aliases. The logs instance uses its own alias so its internal topics (`mm2-configs.logs.internal`, offsets, status) never collide with the main instance on the same target cluster. |
| `source->target.enabled` / `target->source.enabled` | true / false | false | One-way replication only. |
| `target->source.emit.heartbeats.enabled` | false | true | Otherwise MM2 writes a `heartbeats` topic into the SOURCE for the disabled reverse flow. |
| `source->target.topics` | explicit list, each `\\.`-escaped | `.*` | Only approved topics. Each entry is a full-match regex; an unescaped `.` matches any character and could copy extra topics. `scripts/mm2-config-check.py` checks this. |
| `source->target.topics.exclude` | `.*[\-\.]internal, .*\.replica, __.*` | same idea | Safety net if a pattern is ever widened: never copy Kafka/Connect/MM2 internals. |
| `refresh.topics.enabled` / `interval` | true / 300 s | true / 600 s | Picks up a listed topic that is created later, and partition increases (partitions were added several times) within 5 min. Does NOT add topics that are not in the list. |
| `replication.policy.class` | `IdentityReplicationPolicy` | `DefaultReplicationPolicy` (`source.topic`) | Consumers on the target use the same topic names as on the source. Cost: MM2 can't tell replicated from local topics, so never enable the reverse flow with this policy (loops). |
| `sync.topic.configs.enabled` | true | true | Keeps retention etc. aligned. MSK rejects `remote.storage.enable`, which logs a harmless error each refresh (PROBLEMS #7). |
| `sync.topic.acls.enabled` | false | true | No ACLs on these clusters (PLAINTEXT); avoids useless admin calls. |

## Parallelism

| Setting | Value | Why |
|---|---|---|
| `tasks.max` (main) | **32** | History 6 → 24 → 40 → 32. With 6 tasks MM2 copied only ~2/3 of the produced msg/s. Each task is one consumer + one producer, so more tasks = more parallel cross-region connections. 40 saturated the 4 vCPU host (compression + checkpoint work); 32 is the compromise. Tasks above the total partition count of the listed topics stay idle. |
| `tasks.max` (logs) | **36** | Exactly one task per partition: 16 + 4 + 15 + 1 across the 4 log topics. Re-calculate after adding partitions. |
| `tasks.max` (ec2) | 24 | Many small CDC topics; same-region-ish, not CPU bound. |

<a name="tasksmax"></a>Rule of thumb on a 4 vCPU host: up to ~8 tasks per vCPU, never above the total partition count. Watch `load` and `mm2_task_source_record_poll_rate` after each change.

## Consumer (reads the source, cross-region)

| Setting | Main | logs | Default | Why |
|---|---|---|---|---|
| `source.consumer.receive.buffer.bytes` | -1 | -1 | 65536 | -1 = let Linux auto-tune the TCP receive window. With 64 KB, fetches over 200 ms timed out at 30 s. |
| `fetch.max.bytes` | 50 MB | 50 MB | 50 MB (we had 10 MB) | More data per round trip. |
| `max.partition.fetch.bytes` | 20 MB | 50 MB | 1 MB | 1 MB per partition per round trip = max 5 MB/s per partition even with a perfect window. Must be ≥ the 10 MB max message size. |
| `max.poll.records` | 5000 | 10000 | 500 | Hand each task more records per loop; less per-record overhead at 30k msg/s. |
| `request.timeout.ms` | 120 s | 120 s | 30 s | Large fetches over a slow link can exceed 30 s; timeouts caused fetch restarts. |
| `source.admin.request.timeout.ms` / `default.api.timeout.ms`, `admin.timeout.ms` | 120 s / 180 s / 180 s | | 30 s / 60 s / 60 s | MM2 lists topics/groups/offsets on the source every refresh; with 150+ topics and many groups this was timing out. |
| `auto.offset.reset` | (earliest, MM2 default) | **latest** | earliest | logs: logs only; on a new offset store we chose to skip the backlog (PROBLEMS #1). |

## Producer (writes the target, same region)

| Setting | Value | Default | Why |
|---|---|---|---|
| `acks` / `enable.idempotence` / `retries` | all / true / MAX | all / true / MAX (3.x) | No loss, no duplicates from producer retries. Explicit so nobody "optimises" it away. |
| `retry.backoff.ms` | 500 | 100 | Fewer retry storms during MSK maintenance. |
| `batch.size` | 512 KB | 16 KB (we had 64 KB) | Bigger batches = fewer requests and much better lz4 ratio. |
| `linger.ms` | 50 | 0 (5 from Kafka 4.0) | Wait a little to fill batches; 50 ms is small next to the 200 ms read RTT. |
| `compression.type` | lz4 | none | Text/JSON logs compress 3-5x; less MSK storage and network. lz4 is cheapest on CPU. |
| `buffer.memory` | 64 MB | 32 MB | Per task. 32 tasks x 64 MB = 2 GB max, fits in the 8 GB heap. |
| `max.request.size` | 10 MB | 1 MB | Both clusters allow 10 MB messages (`message.max.bytes=10485760`); otherwise big records fail with RecordTooLarge. |
| `request.timeout.ms` / `delivery.timeout.ms` | 30 s / 120 s | 30 s / 120 s | Explicit defaults. |

ec2 uses the older producer values (64 KB / 20 ms / no compression); it has not needed more.

## Offsets, checkpoints, heartbeats

| Setting | Value | Why |
|---|---|---|
| `source->target.groups` / `.exclude` | `.*` / `console-consumer-.*, connect-.*, __.*` | Translate committed offsets of real consumer groups so they can move to the target and resume. Console/test groups and Connect internals are noise. **ec2 inconsistency:** the ec2 file's comment says `connect-*` groups are kept so sink connectors can resume on the target, but its exclude list does exclude `connect-.*`. Decide which is intended and fix the comment or the list. |
| `refresh.groups.*` | true / 300 s | Pick up new groups. |
| `sync.group.offsets.enabled` / interval | true / 60 s | Write translated offsets directly into the target groups (only when the group is inactive on the target). |
| `emit.checkpoints.*` | true / 60 s | Needed for offset translation. |
| `emit.heartbeats.*` | true / 5 s | Heartbeats topic on the target lets us see end-to-end liveness. |
| `offset-syncs.topic.location` | target | Keep MM2 bookkeeping out of the production source cluster. |
| `offset-syncs.topic.retention.ms` | 3 days (live) → **6 h recommended** | After each restart checkpoint tasks re-read the whole offset-syncs topic: 3 days of syncs caused CPU spikes and a fake ~2M backlog (PROBLEMS #9). Only used at topic creation; change the existing topic with kafka-configs. |
| `target.offset.storage.topic` (logs) | `mm2-offsets-v2.logs.internal` | New offset store = fresh start at `latest` (PROBLEMS #1). |
| `*.replication.factor` | 3 | Survive one broker loss (MSK has 3 AZs). |

## Errors and JVM

| Setting | Value | Why |
|---|---|---|
| `errors.log.enable` / `include.messages` | true / true | See which record failed in the journal. Note: logs the payload; turn off `include.messages` if topics carry PII. |
| Heap (`mm2.service.d/heap.conf`) | `-Xms8g -Xmx8g` | Default script heap is 2 GB; 32 tasks need producer buffers (up to 2 GB) + 50 MB fetch buffers per consumer + checkpoint caches. Host has 15 GB. |
| JMX | `JMX_PORT=9999`, bound to 127.0.0.1 | Read by the local exporter only; not exposed on the network. |

## Broker-side (not in this repo, owned by the MSK configuration)

| Setting | Current | Proposed | Why |
|---|---|---|---|
| Source MSK `socket.send.buffer.bytes` | 102400 | 1-4 MB (or -1) | Raises the ~1 MB/s per-connection ceiling for every cross-region reader. Needs a new MSK configuration revision + rolling broker restart. Not applied yet (needs an AWS role with write access). |
