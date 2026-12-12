#!/usr/bin/env python3
"""cutover-check.py - is it safe to move producers and consumers from the source to the target?

Read-only. Uses the Kafka CLI (kafka-get-offsets.sh, kafka-console-consumer.sh,
kafka-consumer-groups.sh); writes nothing to either cluster.

For every topic (from an MM2 properties file, or --topics) it checks:
  1. SOURCE WRITES   is anything still writing to the topic on the source?
                     (end offsets sampled twice, --window seconds apart)
  2. TARGET WRITES   is MM2 still copying into the target? (same check on the target)
  3. LAST RECORD     is the newest record on the target the same as on the source?
                     (timestamp of the last record per partition, both sides; MM2 copies
                     record timestamps unchanged, so equal = fully copied)
  4. PARTITIONS      same partition count on both sides
and for consumer groups (--groups):
  5. ACTIVE ON SOURCE  groups that still have consumers attached on the source
  6. ON TARGET         the group's committed offsets on the target (synced by MM2) and how far
                       behind the target's end they are

Verdict per topic:
  READY          source idle, target idle, last records equal (or both empty)
  SOURCE ACTIVE  producers still write on the source: stop them first
  COPYING        source idle, MM2 is still writing the last records to the target: wait
  NOT COPIED     both sides idle but the target lacks the newest records: MM2 stopped or
                 stuck (check it), or the topic is not in MM2's allow list
  MISMATCH       both idle, but the target's last record is NEWER than the source's
                 (something else writes to the target topic?)
  MISSING        topic (or a partition) is not on the target
Exit code: 0 all READY (and no group still active on the source), 3 not ready, 1 error.

Examples:
  # all topics MM2 copies, 60 s window, plus consumer groups
  scripts/cutover-check.py --src b-1.src:9092 --dst b-1.dst:9092 \\
      --mm2-config /opt/kafka/config/mm2.properties --groups '.*'
  # only two topics, quick (no timestamps)
  scripts/cutover-check.py --src ... --dst ... --topics app.orders,app.payments --window 30 --no-timestamps
  # TLS / SASL clusters: --src-config / --dst-config client.properties (passed as --command-config)
"""
import argparse
import concurrent.futures as cf
import json
import os
import re
import subprocess
import sys
import time

KBIN = os.environ.get('KAFKA_BIN', '/opt/kafka/bin')


def run(cmd, timeout=180):
    p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True,
                       timeout=timeout, env=dict(os.environ, KAFKA_HEAP_OPTS=os.environ.get(
                           'CUTOVER_HEAP_OPTS', '-Xms32m -Xmx256m')))
    return p.returncode, p.stdout, p.stderr


def cfg_args(cfg):
    return ['--command-config', cfg] if cfg else []


def end_offsets(bootstrap, cfg, time_spec='-1'):
    """{(topic, partition): offset} for every non-internal topic (one CLI call)."""
    rc, out, err = run([KBIN + '/kafka-get-offsets.sh', '--bootstrap-server', bootstrap,
                        '--time', time_spec, '--exclude-internal-topics'] + cfg_args(cfg))
    if rc != 0:
        raise SystemExit('kafka-get-offsets.sh failed for %s: %s' % (bootstrap, err.strip()[-500:]))
    res = {}
    for line in out.splitlines():
        m = re.match(r'^(.+):(\d+):(-?\d*)$', line.strip())
        if m:
            res[(m.group(1), int(m.group(2)))] = int(m.group(3)) if m.group(3) not in ('', '-1') else None
    return res


def last_ts(bootstrap, cfg, topic, part, end, timeout_ms):
    """Timestamp (ms) of the last record of a partition, None if empty/unreadable."""
    if not end:
        return None
    rc, out, _ = run([KBIN + '/kafka-console-consumer.sh', '--bootstrap-server', bootstrap,
                      '--topic', topic, '--partition', str(part), '--offset', str(max(end - 1, 0)),
                      '--max-messages', '1', '--timeout-ms', str(timeout_ms),
                      '--property', 'print.timestamp=true', '--property', 'print.value=false',
                      '--property', 'print.key=false'] + (['--consumer.config', cfg] if cfg else []),
                     timeout=timeout_ms / 1000 + 60)
    m = re.search(r'(?:CreateTime|LogAppendTime):(\d+)', out)
    if m:
        return int(m.group(1))
    # last offset may be a transaction marker / compacted away: try a few records back
    if end > 1:
        rc, out, _ = run([KBIN + '/kafka-console-consumer.sh', '--bootstrap-server', bootstrap,
                          '--topic', topic, '--partition', str(part), '--offset', str(max(end - 20, 0)),
                          '--max-messages', '20', '--timeout-ms', str(timeout_ms),
                          '--property', 'print.timestamp=true', '--property', 'print.value=false']
                         + (['--consumer.config', cfg] if cfg else []), timeout=timeout_ms / 1000 + 60)
        ts = [int(x) for x in re.findall(r'(?:CreateTime|LogAppendTime):(\d+)', out)]
        if ts:
            return max(ts)
    return None


def allow_list(path):
    """(include regexes, exclude regexes) of the first <a>-><b>.topics in an MM2 properties file."""
    props, key, val = {}, None, ''
    for raw in open(path):
        line = raw.rstrip('\n')
        if key is None:
            s = line.strip()
            if not s or s.startswith('#') or s.startswith('!'):
                continue
            m = re.match(r'^([^=:\s]+)\s*[=:]\s*(.*)$', s)
            if not m:
                continue
            key, val = m.group(1), m.group(2)
        else:
            val += line.strip()
        if val.endswith('\\') and not val.endswith('\\\\'):
            val = val[:-1]
            continue
        props[key] = val
        key, val = None, ''
    inc = [k for k in props if re.match(r'^[^.]+->[^.]+\.topics$', k)]
    if not inc:
        raise SystemExit('%s: no <source>-><target>.topics setting found' % path)
    k = inc[0]

    def split(v):  # Java properties unescape ("\\." -> "\."), then comma list
        v = re.sub(r'\\(.)', r'\1', v.replace('\\\\', '\x00')).replace('\x00', '\\')
        return [x.strip() for x in v.split(',') if x.strip()]
    exc = props.get(k + '.exclude', '.*[\\-\\.]internal, .*\\.replica, __.*')
    return split(props[k]), split(exc), k


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--src', required=True, help='source bootstrap server(s)')
    ap.add_argument('--dst', required=True, help='target bootstrap server(s)')
    ap.add_argument('--src-config', help='client properties for the source (TLS/SASL)')
    ap.add_argument('--dst-config', help='client properties for the target (TLS/SASL)')
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument('--mm2-config', help='MM2 properties file: check the topics it copies')
    g.add_argument('--topics', help='comma-separated topic names')
    g.add_argument('--topic-regex', help='regex (full match) of topic names')
    ap.add_argument('--window', type=int, default=60, help='seconds between the two offset samples (default 60)')
    ap.add_argument('--no-timestamps', action='store_true', help='skip the last-record check (faster)')
    ap.add_argument('--parallel', type=int, default=8, help='parallel console consumers (default 8)')
    ap.add_argument('--timeout-ms', type=int, default=15000, help='per-partition read timeout (default 15000)')
    ap.add_argument('--groups', help='regex of consumer groups to check (e.g. ".*"); omit to skip')
    ap.add_argument('--json', help='also write the result as JSON to this file')
    ap.add_argument('--kafka-bin', help='Kafka bin directory (default $KAFKA_BIN or /opt/kafka/bin)')
    a = ap.parse_args()
    global KBIN
    if a.kafka_bin:
        KBIN = a.kafka_bin
    if not os.access(KBIN + '/kafka-get-offsets.sh', os.X_OK):
        raise SystemExit('%s/kafka-get-offsets.sh not found: pass --kafka-bin or set KAFKA_BIN' % KBIN)

    t0 = time.strftime('%Y-%m-%d %H:%M:%S %Z')
    print('== cutover check %s   source %s   target %s   window %ds' % (t0, a.src, a.dst, a.window))
    s1, d1 = end_offsets(a.src, a.src_config), end_offsets(a.dst, a.dst_config)
    src_topics = sorted({t for t, _ in s1})
    if a.mm2_config:
        inc, exc, key = allow_list(a.mm2_config)
        topics = [t for t in src_topics if any(re.fullmatch(r, t) for r in inc)
                  and not any(re.fullmatch(r, t) for r in exc)]
        print('   topics from %s (%s): %d of %d source topics' % (a.mm2_config, key, len(topics), len(src_topics)))
        missing_src = [r for r in inc if not any(re.fullmatch(r, t) for t in src_topics)]
        if missing_src:
            print('   allow-list entries with no topic on the source: %d (first: %s)' % (len(missing_src), missing_src[0]))
    elif a.topics:
        topics = [t.strip() for t in a.topics.split(',') if t.strip()]
        for t in topics:
            if t not in src_topics:
                print('   WARN topic %s does not exist on the source' % t)
        topics = [t for t in topics if t in src_topics]
    else:
        topics = [t for t in src_topics if re.fullmatch(a.topic_regex, t)]
    if not topics:
        raise SystemExit('no topics to check')

    print('   sampling end offsets again in %d s ...' % a.window)
    time.sleep(a.window)
    s2, d2 = end_offsets(a.src, a.src_config), end_offsets(a.dst, a.dst_config)

    # last-record timestamps (only partitions with data)
    ts = {}
    if not a.no_timestamps:
        jobs = []
        for (t, p), e in s2.items():
            if t in topics and e:
                jobs.append(('src', a.src, a.src_config, t, p, e))
                if d2.get((t, p)):
                    jobs.append(('dst', a.dst, a.dst_config, t, p, d2[(t, p)]))
        print('   reading the last record of %d partitions (both sides) ...' % (len(jobs)))
        with cf.ThreadPoolExecutor(max_workers=max(1, a.parallel)) as ex:
            futs = {ex.submit(last_ts, b, c, t, p, e, a.timeout_ms): (side, t, p) for side, b, c, t, p, e in jobs}
            for f in cf.as_completed(futs):
                ts[futs[f]] = f.result()

    rows, result = [], {'time': t0, 'window_s': a.window, 'topics': {}, 'groups': {}}
    for t in topics:
        parts = sorted(p for (tt, p) in s2 if tt == t)
        dparts = sorted(p for (tt, p) in d2 if tt == t)
        src_inc = sum((s2.get((t, p)) or 0) - (s1.get((t, p)) or 0) for p in parts)
        dst_inc = sum((d2.get((t, p)) or 0) - (d1.get((t, p)) or 0) for p in dparts)
        lag_s, behind, newer, unknown = 0.0, 0, 0, 0
        for p in parts:
            if not s2.get((t, p)):
                continue                          # empty on the source: nothing to copy
            if (t, p) in d2 and not d2[(t, p)]:
                behind += 1                       # source has data, target partition empty
                continue
            if not a.no_timestamps and (t, p) in d2:
                st, dt = ts.get(('src', t, p)), ts.get(('dst', t, p))
                if st is None or dt is None:
                    unknown += 1                  # could not read one side (timeout, markers)
                elif st > dt:
                    behind += 1
                    lag_s = max(lag_s, (st - dt) / 1000.0)
                elif st < dt:
                    newer += 1
        if not dparts or len(dparts) < len(parts):
            verdict = 'MISSING' if src_inc == 0 or not dparts else 'SOURCE ACTIVE'
        elif src_inc > 0:
            verdict = 'SOURCE ACTIVE'
        elif dst_inc > 0:
            verdict = 'COPYING'
        elif behind:
            verdict = 'NOT COPIED'
        elif newer:
            verdict = 'MISMATCH'
        else:
            verdict = 'READY'
        note = []
        if len(dparts) != len(parts):
            note.append('partitions src %d / dst %d' % (len(parts), len(dparts)))
        if unknown:
            note.append('%d partition(s): last record unreadable (not compared)' % unknown)
        if newer:
            note.append('%d partition(s): target newer than source' % newer)
        rows.append((verdict, t, len(parts), src_inc, dst_inc,
                     ('%.0f' % lag_s) if not a.no_timestamps else '-', '; '.join(note)))
        result['topics'][t] = dict(verdict=verdict, partitions_src=len(parts), partitions_dst=len(dparts),
                                   src_new_records=src_inc, dst_new_records=dst_inc,
                                   last_record_gap_s=None if a.no_timestamps else lag_s, note='; '.join(note))

    order = {'SOURCE ACTIVE': 0, 'MISSING': 1, 'NOT COPIED': 2, 'MISMATCH': 3, 'COPYING': 4, 'READY': 5}
    rows.sort(key=lambda r: (order[r[0]], r[1]))
    w = max([len(r[1]) for r in rows] + [5])
    print()
    print('%-13s  %-*s  %5s  %12s  %12s  %9s  %s' % ('VERDICT', w, 'TOPIC', 'PARTS', 'SRC +REC', 'DST +REC', 'GAP (s)', 'NOTE'))
    for r in rows:
        print('%-13s  %-*s  %5d  %12d  %12d  %9s  %s' % (r[0], w, r[1], r[2], r[3], r[4], r[5], r[6]))
    counts = {}
    for r in rows:
        counts[r[0]] = counts.get(r[0], 0) + 1
    print('\n   topics: ' + ', '.join('%s %d' % (k, counts[k]) for k in sorted(counts, key=lambda k: order[k])))
    print('   SRC +REC = records written on the source during the window (should be 0 at cutover)')
    print('   GAP = source last-record time minus target last-record time (0 = fully copied)')

    # consumer groups
    active_groups = []
    if a.groups:
        print('\n== consumer groups matching %r' % a.groups)
        for side, b, c in (('source', a.src, a.src_config), ('target', a.dst, a.dst_config)):
            rc, out, err = run([KBIN + '/kafka-consumer-groups.sh', '--bootstrap-server', b, '--describe',
                                '--all-groups'] + cfg_args(c), timeout=600)
            if rc != 0 and not out:
                print('   WARN kafka-consumer-groups.sh failed on the %s: %s' % (side, err.strip()[-300:]))
                continue
            g = {}
            for line in out.splitlines():
                f = line.split()
                if len(f) < 9 or f[0] == 'GROUP' or not re.fullmatch(a.groups, f[0]) or f[1] not in topics:
                    continue
                d = g.setdefault(f[0], {'members': set(), 'lag': 0, 'parts': 0, 'nooffset': 0})
                d['parts'] += 1
                if f[6] != '-':
                    d['members'].add(f[6])
                if f[5].isdigit():
                    d['lag'] += int(f[5])
                if f[3] == '-':
                    d['nooffset'] += 1
            result['groups'][side] = {k: dict(active_members=len(v['members']), lag=v['lag'], partitions=v['parts'],
                                              partitions_without_offset=v['nooffset']) for k, v in g.items()}
        src_g, dst_g = result['groups'].get('source', {}), result['groups'].get('target', {})
        print('%-40s  %-18s  %10s  %-18s  %10s' % ('GROUP', 'SOURCE', 'SRC LAG', 'TARGET', 'DST LAG'))
        for name in sorted(set(src_g) | set(dst_g)):
            s, d = src_g.get(name), dst_g.get(name)
            if s and s['active_members']:
                active_groups.append(name)
            ss = ('ACTIVE (%d)' % s['active_members'] if s['active_members'] else 'stopped') if s else '-'
            ds = ('ACTIVE (%d)' % d['active_members'] if d and d['active_members'] else
                  ('offsets synced' if d and d['partitions_without_offset'] == 0 else
                   ('partly synced' if d else 'NOT ON TARGET')))
            print('%-40s  %-18s  %10s  %-18s  %10s' % (name[:40], ss, s['lag'] if s else '-', ds, d['lag'] if d else '-'))
        print('   SOURCE ACTIVE = consumers still attached to the source: stop them before starting them on the target.')
        print('   TARGET "offsets synced" = MM2 copied the committed offsets; DST LAG = records the group will read first.')
        print('   MM2 only syncs offsets of groups with NO active member on the target.')

    if a.json:
        with open(a.json, 'w') as fh:
            json.dump(result, fh, indent=2, default=list)
        print('\n   JSON written to %s' % a.json)

    ready = all(r[0] == 'READY' for r in rows) and not active_groups
    print('\n== RESULT: %s' % ('READY FOR CUTOVER' if ready else 'NOT READY (see the rows above)'))
    return 0 if ready else 3


if __name__ == '__main__':
    try:
        sys.exit(main())
    except subprocess.TimeoutExpired as e:
        print('ERROR: command timed out: %s' % ' '.join(e.cmd[:4]), file=sys.stderr)
        sys.exit(1)
