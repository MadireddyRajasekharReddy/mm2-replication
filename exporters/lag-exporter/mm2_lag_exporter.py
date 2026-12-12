#!/usr/bin/env python3
"""
mm2_lag_exporter.py - Prometheus exporter for MirrorMaker 2 per-partition lag
(source MSK vs target MSK). Same columns as mm2-partition-lag.sh:

  SRC_END, SRC_+INC, SRC_MSG/S, SRC_LAST, DST_END, DST_+INC, DST_MSG/S, DST_LAST,
  LAG (s) = src last-message ts - dst last-message ts, STATUS

How it works
  * A background thread collects every MM2LAG_INTERVAL seconds; /metrics serves the
    cached result, so a scrape costs nothing.
  * End offsets: ONE kafka-get-offsets.sh call per cluster for all selected topics
    (topic regex), not one per topic.
  * Last-message timestamp: one kafka-console-consumer.sh read of offset end-1 per
    partition, only for MM2LAG_TS_TOPICS, and only for partitions whose end offset
    moved since the last cycle (idle partitions reuse the cached timestamp).
  * Python 3.7+ standard library only. Configuration via environment variables
    (see /etc/mm2-lag-exporter.env written by the installer).

Endpoints:  /metrics   /table (plain-text table like the shell script)   /allowlist   /healthz
Test mode:  mm2_lag_exporter.py --once   (one collection, prints table + metrics)
"""
import json
import os
import re
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# ---------------------------------------------------------------- config
E = os.environ.get
SIDES = {
    "src": E("MM2LAG_SRC", ""),
    "dst": E("MM2LAG_DST", ""),
}
KAFKA_BIN = E("MM2LAG_KAFKA_BIN", "/opt/kafka/bin")
# Topics: "mm2" (= the MM2 allow lists, re-read every MM2LAG_ALLOWLIST_REFRESH s),
# a comma list of names, "re:<java regex>", or "all" (every non-internal topic)
TOPICS = E("MM2LAG_TOPICS", "mm2")
# Where the MM2 allow lists come from (comma list, all are combined):
#   configtopic:<topic>  MM2's connector-config topic on MM2LAG_CONFIG_CLUSTER (dedicated MM2
#                        keeps it as mm2-configs.<source alias>.internal on the TARGET cluster)
#   file:<path>          an MM2 .properties file (<src>-><dst>.topics / .topics.exclude)
ALLOWLIST_SOURCES = E("MM2LAG_ALLOWLIST_SOURCES",
                      "configtopic:mm2-configs.source.internal,configtopic:mm2-configs.logs.internal")
CONFIG_CLUSTER = E("MM2LAG_CONFIG_CLUSTER", "dst")
ALLOWLIST_REFRESH = int(E("MM2LAG_ALLOWLIST_REFRESH", "600"))
# Topics that also get last-message timestamps (=> LAG / STATUS). Costly: one JVM per moving
# partition per side per cycle. "same" = every reported topic, capped at MM2LAG_TS_MAX_TOPICS.
TS_TOPICS = E("MM2LAG_TS_TOPICS", "app.logs.topic-b")
TS_MAX_TOPICS = int(E("MM2LAG_TS_MAX_TOPICS", "10"))
# Topics never reported (python regex, matched against the full name)
EXCLUDE = E("MM2LAG_EXCLUDE", r"(__.*|.*\.internal|heartbeats|mm2-.*|connect-.*)")
INTERVAL = int(E("MM2LAG_INTERVAL", "60"))
PORT = int(E("MM2LAG_PORT", "9405"))
LISTEN = E("MM2LAG_LISTEN", "0.0.0.0")
PARALLEL = int(E("MM2LAG_PARALLEL", "8"))            # concurrent console-consumer JVMs
CONSUMER_TIMEOUT = int(E("MM2LAG_CONSUMER_TIMEOUT", "20"))
OFFSETS_TIMEOUT = int(E("MM2LAG_OFFSETS_TIMEOUT", "120"))
OK_LAG = int(E("MM2LAG_OK_LAG", "60"))
# Replication pipeline name, added as a pipeline="..." label to every metric (e.g. msk, ec2).
# Use the same value as the pipeline label your Prometheus adds to that pipeline's MM2 JMX targets.
PIPELINE = E("MM2LAG_PIPELINE", "")
COMMAND_CONFIG = E("MM2LAG_COMMAND_CONFIG", "")      # optional client .properties (TLS/IAM)

CHILD_ENV = dict(os.environ)
CHILD_ENV.setdefault("KAFKA_HEAP_OPTS", "-Xms32m -Xmx128m")
CHILD_ENV.pop("JMX_PORT", None)                      # never let child JVMs grab the MM2 JMX port
CHILD_ENV.pop("KAFKA_JMX_OPTS", None)

STATUS_CODES = {
    "OK": 0, "IDLE": 1, "CATCHING UP": 2, "LAGGING": 3, "FALLING BEHIND": 4,
    "STALLED": 5, "NO DST MSG": 6, "NO SRC MSG": 7, "DST MISSING": 8,
    "SRC MISSING": 9, "FETCH ERROR": 10, "NO TS": 11,
}

# mm2lag_topic_state: presence of each topic on source/target and in the MM2 allow lists
TOPIC_STATES = {
    "BOTH, IN MM2 SCOPE": 0, "BOTH, NOT IN ALLOW LIST": 1, "SRC ONLY, MISSING ON TARGET": 2,
    "SRC ONLY, NOT IN ALLOW LIST": 3, "TARGET ONLY": 4,
    "BOTH, NO ALLOW LIST": 5, "SRC ONLY, NO ALLOW LIST": 6,
}

# ---------------------------------------------------------------- parsing
OFFSET_LINE = re.compile(r"^(?P<t>[^\s:]+):(?P<p>\d+):(?P<o>\d+)\s*$")
TS_RE = re.compile(r"(?:CreateTime|LogAppendTime):(-?\d+)")
EXCLUDE_RE = re.compile(EXCLUDE) if EXCLUDE else None


def parse_offsets(text):
    """kafka-get-offsets.sh output 'topic:partition:offset' -> {topic: {p: off}}"""
    out = {}
    for line in text.splitlines():
        m = OFFSET_LINE.match(line.strip())
        if m:
            out.setdefault(m.group("t"), {})[int(m.group("p"))] = int(m.group("o"))
    return out


def parse_ts(text):
    """console-consumer output with print.timestamp=true -> epoch ms or None"""
    m = TS_RE.search(text)
    if not m:
        return None
    v = int(m.group(1))
    return v if v > 0 else None


def topic_selector(spec):
    """returns (java_regex_for_cli or None, python_predicate)"""
    spec = spec.strip()
    if spec.lower() == "all":
        return None, lambda t: True
    if spec.startswith("re:"):
        rx = spec[3:]
        prx = re.compile(rx)
        return rx, lambda t: prx.fullmatch(t) is not None
    names = [t.strip() for t in spec.split(",") if t.strip()]
    s = set(names)
    jrx = "^(" + "|".join(re.sub(r"([.\-+*?^$()\[\]{}|\\])", r"\\\1", n) for n in names) + ")$"
    return jrx, lambda t: t in s


MM2_MODE = TOPICS.strip().lower() == "mm2"
TOPIC_RX, TOPIC_OK = topic_selector("all" if MM2_MODE else TOPICS)
TS_SAME = TS_TOPICS.strip().lower() == "same"
_, TS_SEL = topic_selector("all" if TS_SAME else TS_TOPICS)


def wanted(t):
    """static filter applied to every offsets fetch (allow lists are applied later)"""
    return TOPIC_OK(t) and not (EXCLUDE_RE and EXCLUDE_RE.fullmatch(t))


# ---------------------------------------------------------------- MM2 allow lists
MM2_DEFAULT_EXCLUDE = [r".*[\-\.]internal", r".*\.replica", r"__.*"]   # MM2's own default


def split_list(v):
    """Kafka ConfigDef LIST: comma separated, trimmed"""
    return [x.strip() for x in (v or "").split(",") if x.strip()]


def compile_list(pats, where):
    out = []
    for pat in pats:
        try:
            out.append(re.compile(pat))
        except re.error as e:
            print("WARN %s: bad regex %r (%s), ignored" % (where, pat, e), file=sys.stderr, flush=True)
    return out


def load_properties(text):
    """java.util.Properties format: comments, continuation lines, escapes"""
    props, buf = {}, ""
    for raw in text.splitlines():
        line = raw.lstrip() if buf else raw.strip()
        if not buf and (not line or line[0] in "#!"):
            continue
        trail = len(line) - len(line.rstrip("\\"))
        if trail % 2 == 1:
            buf += line[:-1]
            continue
        line, buf = buf + line, ""
        m = re.match(r"((?:\\.|[^=:\s\\])+)\s*[=:\s]\s*(.*)$", line)
        if not m:
            k, v = line, ""
        else:
            k, v = m.group(1), m.group(2)
        props[unescape_prop(k)] = unescape_prop(v)
    return props


def unescape_prop(v):
    out, i = [], 0
    while i < len(v):
        c = v[i]
        if c == "\\" and i + 1 < len(v):
            n = v[i + 1]
            if n == "u" and i + 5 < len(v):
                try:
                    out.append(chr(int(v[i + 2:i + 6], 16))); i += 6; continue
                except ValueError:
                    pass
            out.append({"t": "\t", "n": "\n", "r": "\r", "f": "\f"}.get(n, n)); i += 2; continue
        out.append(c); i += 1
    return "".join(out)


def rules_from_properties(props, label):
    """one rule per <src>-><dst> flow that has a .topics key (or global topics=)"""
    rules = []
    flows = set()
    for k in props:
        m = re.match(r"^([^\s>]+)->([^\s.]+)\.(topics|topics\.exclude|topics\.blacklist|enabled)$", k)
        if m:
            flows.add((m.group(1), m.group(2)))
    for a, b in sorted(flows):
        pre = "%s->%s." % (a, b)
        if props.get(pre + "enabled", "true").strip().lower() == "false":
            continue
        inc = props.get(pre + "topics", props.get("topics", ".*"))
        exc = props.get(pre + "topics.exclude", props.get(pre + "topics.blacklist",
                        props.get("topics.exclude", props.get("topics.blacklist"))))
        rules.append({"source": "%s %s->%s" % (label, a, b), "include": split_list(inc),
                      "exclude": split_list(exc) if exc is not None else MM2_DEFAULT_EXCLUDE})
    return rules


def rules_from_config_topic(text, label):
    """Kafka Connect config topic dump (key<TAB>value per line, last value per key wins)"""
    latest = {}
    for line in text.splitlines():
        if "\t" not in line:
            continue
        k, v = line.split("\t", 1)
        if k.startswith("connector-"):
            latest[k] = v.strip()
    rules = []
    for k, v in sorted(latest.items()):
        if v in ("", "null"):
            continue                                   # tombstone: connector deleted
        try:
            props = json.loads(v).get("properties", {})
        except (ValueError, AttributeError):
            continue
        if not str(props.get("connector.class", "")).endswith("MirrorSourceConnector"):
            continue
        exc = props.get("topics.exclude", props.get("topics.blacklist"))
        rules.append({"source": "%s %s (%s->%s)" % (label, k[len("connector-"):],
                                                     props.get("source.cluster.alias", "?"),
                                                     props.get("target.cluster.alias", "?")),
                      "include": split_list(props.get("topics", ".*")),
                      "exclude": split_list(exc) if exc is not None else MM2_DEFAULT_EXCLUDE})
    return rules


def read_config_topic(topic):
    cmd = [os.path.join(KAFKA_BIN, "kafka-console-consumer.sh"), "--bootstrap-server", SIDES[CONFIG_CLUSTER],
           "--topic", topic, "--from-beginning", "--timeout-ms", "15000",
           "--property", "print.key=true", "--property", "key.separator=\t"]
    if COMMAND_CONFIG:
        cmd += ["--consumer.config", COMMAND_CONFIG]
    rc, out, err = run(cmd, 90)
    return out, err


class AllowList:
    def __init__(self, spec):
        self.spec = split_list(spec)
        self.by_source = {}       # source spec -> list of rules (last good)
        self.status = {}          # source spec -> (ok 0/1, n_rules, message)
        self.compiled = []
        self.loaded_at = 0.0

    def refresh(self):
        for src in self.spec:
            kind, _, arg = src.partition(":")
            try:
                if kind == "file":
                    with open(arg) as f:
                        rules = rules_from_properties(load_properties(f.read()), "file " + arg)
                elif kind == "configtopic":
                    out, err = read_config_topic(arg)
                    rules = rules_from_config_topic(out, "configtopic " + arg)
                    if not rules:
                        raise RuntimeError("no MirrorSourceConnector config found in %s: %s"
                                           % (arg, (err or "empty").strip()[-200:]))
                else:
                    raise RuntimeError("unknown allow-list source %r" % src)
                self.by_source[src] = rules
                self.status[src] = (1, len(rules), "ok")
            except Exception as e:   # keep the last good rules of this source
                self.status[src] = (0, len(self.by_source.get(src, [])), str(e)[:300])
                print("WARN allow list %s: %s" % (src, e), file=sys.stderr, flush=True)
        comp = []
        for rules in self.by_source.values():
            for r in rules:
                comp.append((r, compile_list(r["include"], r["source"]), compile_list(r["exclude"], r["source"])))
        self.compiled = comp
        self.loaded_at = time.time()

    def loaded(self):
        return bool(self.compiled)

    def match(self, t):
        """name of the first rule that replicates topic t, or None"""
        for r, inc, exc in self.compiled:
            if any(p.fullmatch(t) for p in inc) and not any(p.fullmatch(t) for p in exc):
                return r["source"]
        return None

    def describe(self):
        L = ["allow-list sources (refresh every %ds, last %s):" %
             (ALLOWLIST_REFRESH, time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(self.loaded_at)) if self.loaded_at else "never")]
        for src in self.spec:
            ok, n, msg = self.status.get(src, (0, 0, "not read yet"))
            L.append("  %-60s %s, %d rule(s)%s" % (src, "OK" if ok else "FAILED", n, "" if ok else ": " + msg))
        for r, _, _ in self.compiled:
            L.append("  rule: %s" % r["source"])
            L.append("    include: %s" % ", ".join(r["include"]))
            L.append("    exclude: %s" % ", ".join(r["exclude"]))
        return "\n".join(L) + "\n"


ALLOW = AllowList(ALLOWLIST_SOURCES)


# ---------------------------------------------------------------- kafka CLI
def run(cmd, timeout):
    try:
        p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                           timeout=timeout, env=CHILD_ENV, universal_newlines=True)
        return p.returncode, p.stdout, p.stderr
    except subprocess.TimeoutExpired as e:
        return 124, (e.stdout or "") if isinstance(e.stdout, str) else "", "timeout"
    except OSError as e:
        return 127, "", str(e)


def cc_args():
    return ["--command-config", COMMAND_CONFIG] if COMMAND_CONFIG else []


def fetch_end_offsets(side):
    cmd = [os.path.join(KAFKA_BIN, "kafka-get-offsets.sh"), "--bootstrap-server", SIDES[side],
           "--time", "-1", "--exclude-internal-topics"] + cc_args()
    if TOPIC_RX:
        cmd += ["--topic", TOPIC_RX]
    t0 = time.time()
    rc, out, err = run(cmd, OFFSETS_TIMEOUT)
    t1 = time.time()
    offs = {t: ps for t, ps in parse_offsets(out).items() if wanted(t)}
    error = None
    if not offs:
        error = (err or out or "rc=%d" % rc).strip()[-300:]
    return offs, (t0 + t1) / 2.0, error


def fetch_last_ts(side, topic, p, end):
    if end <= 0:
        return None, None
    cmd = [os.path.join(KAFKA_BIN, "kafka-console-consumer.sh"), "--bootstrap-server", SIDES[side],
           "--topic", topic, "--partition", str(p), "--offset", str(end - 1),
           "--max-messages", "1", "--timeout-ms", str(CONSUMER_TIMEOUT * 1000),
           "--property", "print.timestamp=true", "--property", "print.key=false",
           "--property", "print.value=false"]
    if COMMAND_CONFIG:
        cmd += ["--consumer.config", COMMAND_CONFIG]
    rc, out, err = run(cmd, CONSUMER_TIMEOUT + 30)
    ts = parse_ts(out)
    return ts, (None if ts else (err or "no record").strip()[-200:])


# ---------------------------------------------------------------- state
class State:
    def __init__(self):
        self.lock = threading.Lock()
        self.metrics_text = "# no collection finished yet\n"
        self.table_text = "no collection finished yet\n"
        self.prev_off = {}       # (side, topic, p) -> end offset
        self.prev_ms = {}        # side -> sample time (s)
        self.ts_cache = {}       # (side, topic, p) -> (end, ts_ms)
        self.errors = {}         # (side, stage) -> count
        self.last_ok = 0.0
        self.last_duration = 0.0
        self.cycles = 0
        self.not_allowed = []    # source topics in no allow list
        self.missing_dst = []    # allowed topics not on the target
        self.ts_capped = 0
        self.topic_state = {}    # topic -> (state code, src partitions, dst partitions)
        self.allow_text = "allow lists not read yet\n"


S = State()


def status_of(se, de, sts, dts, sd, dd, sr, dr, lag, ts_wanted, side_err):
    if side_err.get("src"):
        return "FETCH ERROR"
    if side_err.get("dst"):
        return "FETCH ERROR"
    if se is None:
        return "SRC MISSING"
    if de is None:
        return "DST MISSING"
    if se == 0:
        return "IDLE"            # empty source partition: nothing to replicate, no timestamp to read
    if not ts_wanted:
        return "NO TS"
    if sts is None:
        return "NO SRC MSG"
    if dts is None:
        return "NO DST MSG"
    if sd is not None and dd is not None and sd == 0 and dd == 0:
        return "IDLE" if lag <= OK_LAG else "STALLED"
    if lag <= OK_LAG:
        return "OK"
    if sr is None or dr is None:
        return "LAGGING"
    if dr > sr * 1.05:
        return "CATCHING UP"
    return "FALLING BEHIND"


def esc(v):
    return str(v).replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ")


def collect_once():
    t_start = time.time()
    if MM2_MODE and (not ALLOW.loaded() or time.time() - ALLOW.loaded_at >= ALLOWLIST_REFRESH):
        ALLOW.refresh()
    with ThreadPoolExecutor(max_workers=2) as ex:
        futs = {s: ex.submit(fetch_end_offsets, s) for s in SIDES}
        res = {s: f.result() for s, f in futs.items()}
    offs = {s: res[s][0] for s in SIDES}
    # per-topic presence on both clusters + allow list, for every topic (before any filtering)
    if not any(res[s][2] for s in SIDES):
        use_allow = MM2_MODE and ALLOW.loaded()
        st = {}
        for t in set(offs["src"]) | set(offs["dst"]):
            ins, ind = t in offs["src"], t in offs["dst"]
            ok = bool(ALLOW.match(t)) if use_allow else None
            if ins and ind:
                code = TOPIC_STATES["BOTH, NO ALLOW LIST" if ok is None else
                                    "BOTH, IN MM2 SCOPE" if ok else "BOTH, NOT IN ALLOW LIST"]
            elif ins:
                code = TOPIC_STATES["SRC ONLY, NO ALLOW LIST" if ok is None else
                                    "SRC ONLY, MISSING ON TARGET" if ok else "SRC ONLY, NOT IN ALLOW LIST"]
            else:
                code = TOPIC_STATES["TARGET ONLY"]
            st[t] = (code, len(offs["src"].get(t, {})), len(offs["dst"].get(t, {})))
        S.topic_state = st
    if MM2_MODE and ALLOW.loaded():
        src_topics = set(offs["src"])
        allowed = {t for t in src_topics | set(offs["dst"]) if ALLOW.match(t)}
        S.not_allowed = sorted(src_topics - allowed)
        S.missing_dst = sorted(t for t in allowed if t in src_topics and t not in offs["dst"]) if not res["dst"][2] else []
        offs = {s: {t: ps for t, ps in offs[s].items() if t in allowed} for s in SIDES}
    else:
        S.not_allowed, S.missing_dst = [], []
    # timestamp topics: explicit list, or "same" = all reported topics capped at TS_MAX_TOPICS
    ts_topics = sorted(t for t in set(offs["src"]) | set(offs["dst"]) if TS_SEL(t))
    S.ts_capped = 1 if len(ts_topics) > TS_MAX_TOPICS else 0
    if S.ts_capped:
        print("WARN %d timestamp topics > MM2LAG_TS_MAX_TOPICS=%d, using the first %d" %
              (len(ts_topics), TS_MAX_TOPICS, TS_MAX_TOPICS), file=sys.stderr, flush=True)
    ts_set = set(ts_topics[:TS_MAX_TOPICS])
    TS_OK = ts_set.__contains__
    sample_t = {s: res[s][1] for s in SIDES}
    side_err = {s: res[s][2] for s in SIDES}
    for s in SIDES:
        if side_err[s]:
            S.errors[(s, "offsets")] = S.errors.get((s, "offsets"), 0) + 1
            print("WARN %s offsets: %s" % (s, side_err[s]), file=sys.stderr, flush=True)

    # timestamps: only partitions whose end offset changed (or never read)
    jobs, ts_now = [], {}
    for s in SIDES:
        for t, ps in offs[s].items():
            if not TS_OK(t):
                continue
            for p, end in ps.items():
                c = S.ts_cache.get((s, t, p))
                if c and c[0] == end:
                    ts_now[(s, t, p)] = c[1]
                else:
                    jobs.append((s, t, p, end))
    if jobs:
        with ThreadPoolExecutor(max_workers=PARALLEL) as ex:
            for (s, t, p, end), (ts, err) in zip(jobs, ex.map(lambda j: fetch_last_ts(*j), jobs)):
                ts_now[(s, t, p)] = ts
                if ts is not None:
                    S.ts_cache[(s, t, p)] = (end, ts)
                else:
                    S.ts_cache.pop((s, t, p), None)
                    if end > 0:
                        S.errors[(s, "timestamp")] = S.errors.get((s, "timestamp"), 0) + 1

    el = {s: (sample_t[s] - S.prev_ms[s]) if s in S.prev_ms and not side_err[s] else None for s in SIDES}
    topics = sorted(set(offs["src"]) | set(offs["dst"]))
    rows = []
    for t in topics:
        ps = sorted(set(offs["src"].get(t, {})) | set(offs["dst"].get(t, {})))
        tsw = TS_OK(t)
        for p in ps:
            r = {"topic": t, "p": p}
            for s in SIDES:
                end = offs[s].get(t, {}).get(p)
                prev = S.prev_off.get((s, t, p))
                inc = (end - prev) if end is not None and prev is not None else None
                rate = (inc / el[s]) if inc is not None and el[s] and el[s] > 0 else None
                r[s] = {"end": end, "inc": inc, "rate": rate, "ts": ts_now.get((s, t, p)) if tsw else None}
            lag = None
            if r["src"]["ts"] is not None and r["dst"]["ts"] is not None:
                lag = max(0, (r["src"]["ts"] - r["dst"]["ts"]) // 1000)
            r["lag"] = lag
            r["status"] = status_of(r["src"]["end"], r["dst"]["end"], r["src"]["ts"], r["dst"]["ts"],
                                    r["src"]["inc"], r["dst"]["inc"], r["src"]["rate"], r["dst"]["rate"],
                                    lag, tsw, side_err)
            rows.append(r)

    # remember for next cycle (keep old values for a side that failed)
    for s in SIDES:
        if side_err[s]:
            continue
        for t, ps in offs[s].items():
            for p, end in ps.items():
                S.prev_off[(s, t, p)] = end
        S.prev_ms[s] = sample_t[s]

    duration = time.time() - t_start
    metrics = render_metrics(rows, side_err, duration, len(jobs))
    table = render_table(rows, side_err)
    with S.lock:
        S.metrics_text, S.table_text = metrics, table
        S.last_duration = duration
        S.cycles += 1
        if not any(side_err.values()):
            S.last_ok = time.time()
    return rows


# ---------------------------------------------------------------- output
def render_metrics(rows, side_err, duration, ts_reads):
    L = []

    def h(name, typ, help_):
        L.append("# HELP %s %s" % (name, help_))
        L.append("# TYPE %s %s" % (name, typ))

    def lbl(side, r):
        if side:
            return '{side="%s",topic="%s",partition="%d"}' % (side, esc(r["topic"]), r["p"])
        return '{topic="%s",partition="%d"}' % (esc(r["topic"]), r["p"])

    h("mm2lag_end_offset", "gauge", "Log end offset of the partition (SRC_END / DST_END)")
    for r in rows:
        for s in SIDES:
            if r[s]["end"] is not None:
                L.append("mm2lag_end_offset%s %d" % (lbl(s, r), r[s]["end"]))
    h("mm2lag_offset_increase", "gauge", "End offset increase over the last collection interval (+INC)")
    for r in rows:
        for s in SIDES:
            if r[s]["inc"] is not None:
                L.append("mm2lag_offset_increase%s %d" % (lbl(s, r), r[s]["inc"]))
    h("mm2lag_messages_per_second", "gauge", "Produce rate over the last collection interval (MSG/S)")
    for r in rows:
        for s in SIDES:
            if r[s]["rate"] is not None:
                L.append("mm2lag_messages_per_second%s %.3f" % (lbl(s, r), r[s]["rate"]))
    h("mm2lag_last_message_timestamp_seconds", "gauge", "Record timestamp of the last message (LAST)")
    for r in rows:
        for s in SIDES:
            if r[s]["ts"] is not None:
                L.append("mm2lag_last_message_timestamp_seconds%s %.3f" % (lbl(s, r), r[s]["ts"] / 1000.0))
    h("mm2lag_lag_seconds", "gauge", "Source last-message ts minus target last-message ts (LAG)")
    for r in rows:
        if r["lag"] is not None:
            L.append("mm2lag_lag_seconds%s %d" % (lbl(None, r), r["lag"]))
    h("mm2lag_status", "gauge", "Status code: " + ", ".join("%d=%s" % (v, k) for k, v in STATUS_CODES.items()))
    for r in rows:
        L.append("mm2lag_status%s %d" % (lbl(None, r), STATUS_CODES[r["status"]]))
    h("mm2lag_status_info", "gauge", "Always 1; status text in the status label (STATUS)")
    for r in rows:
        L.append('mm2lag_status_info{topic="%s",partition="%d",status="%s"} 1' % (esc(r["topic"]), r["p"], r["status"]))
    h("mm2lag_topic_max_lag_seconds", "gauge", "Max LAG over the topic's partitions")
    mx = {}
    for r in rows:
        if r["lag"] is not None:
            mx[r["topic"]] = max(mx.get(r["topic"], 0), r["lag"])
    for t, v in sorted(mx.items()):
        L.append('mm2lag_topic_max_lag_seconds{topic="%s"} %d' % (esc(t), v))

    if MM2_MODE:
        h("mm2lag_allowlist_up", "gauge", "1 if this allow-list source was read on the last refresh")
        for src in ALLOW.spec:
            ok, nr, _ = ALLOW.status.get(src, (0, 0, ""))
            L.append('mm2lag_allowlist_up{source="%s"} %d' % (esc(src), ok))
        h("mm2lag_allowlist_rules", "gauge", "MirrorSourceConnector rules (flows) read from this source")
        for src in ALLOW.spec:
            L.append('mm2lag_allowlist_rules{source="%s"} %d' % (esc(src), ALLOW.status.get(src, (0, 0, ""))[1]))
        h("mm2lag_allowlist_refresh_timestamp_seconds", "gauge", "Last allow-list refresh")
        L.append("mm2lag_allowlist_refresh_timestamp_seconds %.0f" % ALLOW.loaded_at)
        h("mm2lag_topic_not_in_allowlist", "gauge", "Source topic matched by no MM2 allow list (not replicated)")
        for t in S.not_allowed:
            L.append('mm2lag_topic_not_in_allowlist{topic="%s"} 1' % esc(t))
        h("mm2lag_topics_not_in_allowlist", "gauge", "Count of source topics in no MM2 allow list")
        L.append("mm2lag_topics_not_in_allowlist %d" % len(S.not_allowed))
        h("mm2lag_topic_missing_on_target", "gauge", "Topic in an allow list and on the source but not on the target")
        for t in S.missing_dst:
            L.append('mm2lag_topic_missing_on_target{topic="%s"} 1' % esc(t))
    h("mm2lag_topic_state", "gauge", "Topic presence: " + ", ".join("%d=%s" % (v, k) for k, v in TOPIC_STATES.items()))
    for t, (code, _, _) in sorted(S.topic_state.items()):
        L.append('mm2lag_topic_state{topic="%s"} %d' % (esc(t), code))
    h("mm2lag_topic_partitions", "gauge", "Partition count of the topic on each cluster (absent = topic not there)")
    for t, (_, ns, nd) in sorted(S.topic_state.items()):
        for s, n in (("src", ns), ("dst", nd)):
            if n:
                L.append('mm2lag_topic_partitions{side="%s",topic="%s"} %d' % (s, esc(t), n))
    h("mm2lag_ts_topics_capped", "gauge", "1 if MM2LAG_TS_TOPICS selected more than MM2LAG_TS_MAX_TOPICS topics")
    L.append("mm2lag_ts_topics_capped %d" % S.ts_capped)
    h("mm2lag_up", "gauge", "1 if end offsets were read from the cluster in the last cycle")
    for s in SIDES:
        L.append('mm2lag_up{side="%s"} %d' % (s, 0 if side_err[s] else 1))
    h("mm2lag_errors_total", "counter", "Collection errors by side and stage")
    for (s, stage), n in sorted(S.errors.items()):
        L.append('mm2lag_errors_total{side="%s",stage="%s"} %d' % (s, stage, n))
    h("mm2lag_collect_duration_seconds", "gauge", "Duration of the last collection cycle")
    L.append("mm2lag_collect_duration_seconds %.3f" % duration)
    h("mm2lag_timestamp_reads", "gauge", "Console-consumer reads in the last cycle")
    L.append("mm2lag_timestamp_reads %d" % ts_reads)
    h("mm2lag_collect_timestamp_seconds", "gauge", "When the last collection cycle finished")
    L.append("mm2lag_collect_timestamp_seconds %.3f" % time.time())
    h("mm2lag_partitions", "gauge", "Partitions reported")
    L.append("mm2lag_partitions %d" % len(rows))
    if PIPELINE:
        pl = 'pipeline="%s"' % esc(PIPELINE)
        for i, line in enumerate(L):
            if line.startswith("#"):
                continue
            name, rest = line.split(" ", 1) if "{" not in line.split(" ", 1)[0] else (None, None)
            if name is not None:
                L[i] = "%s{%s} %s" % (name, pl, rest)
            else:
                b = line.index("{")
                L[i] = line[:b + 1] + pl + "," + line[b + 1:]
    return "\n".join(L) + "\n"


def fmt_ts(ms):
    if ms is None:
        return "-"
    return time.strftime("%m-%d %H:%M:%S", time.localtime(ms / 1000.0))


def fmt_dur(s):
    if s is None:
        return "-"
    if s >= 86400:
        return "%dd%02dh%02dm" % (s // 86400, s % 86400 // 3600, s % 3600 // 60)
    if s >= 3600:
        return "%dh%02dm%02ds" % (s // 3600, s % 3600 // 60, s % 60)
    if s >= 60:
        return "%dm%02ds" % (s // 60, s % 60)
    return "%ds" % s


def n(v, f="%d"):
    return "-" if v is None else f % v


def render_table(rows, side_err):
    out = [time.strftime("==== %Y-%m-%d %H:%M:%S %Z ====")]
    for s in SIDES:
        if side_err[s]:
            out.append("! %s offsets failed: %s" % (s, side_err[s]))
    if MM2_MODE:
        bad = [src for src in ALLOW.spec if not ALLOW.status.get(src, (0,))[0]]
        out.append("allow lists: %d rule(s)%s; %d source topic(s) in no allow list; %d missing on target (see /allowlist)" %
                   (len(ALLOW.compiled), ", FAILED: " + ", ".join(bad) if bad else "", len(S.not_allowed), len(S.missing_dst)))
    fmt = "%-4s | %14s %10s %9s %-14s | %14s %10s %9s %-14s | %10s  %s"
    cur = None
    for r in rows:
        if r["topic"] != cur:
            cur = r["topic"]
            out += ["", "Topic: " + cur,
                    fmt % ("P", "SRC_END", "SRC_+INC", "SRC_MSG/S", "SRC_LAST", "DST_END", "DST_+INC",
                           "DST_MSG/S", "DST_LAST", "LAG", "STATUS"), "-" * 150]
        a, b = r["src"], r["dst"]
        out.append(fmt % (r["p"], n(a["end"]), n(a["inc"]), n(a["rate"], "%.1f"), fmt_ts(a["ts"]),
                          n(b["end"]), n(b["inc"]), n(b["rate"], "%.1f"), fmt_ts(b["ts"]),
                          fmt_dur(r["lag"]), r["status"]))
    return "\n".join(out) + "\n"


# ---------------------------------------------------------------- server
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        path = self.path.split("?")[0]
        with S.lock:
            if path in ("/metrics", "/"):
                body, ctype, code = S.metrics_text, "text/plain; version=0.0.4", 200
            elif path == "/table":
                body, ctype, code = S.table_text, "text/plain; charset=utf-8", 200
            elif path == "/allowlist":
                body = ALLOW.describe() if MM2_MODE else "MM2LAG_TOPICS is not 'mm2'\n"
                if MM2_MODE:
                    body += "\nsource topics in NO allow list (%d):\n" % len(S.not_allowed)
                    body += "".join("  %s\n" % t for t in S.not_allowed)
                    body += "\nallowed topics missing on target (%d):\n" % len(S.missing_dst)
                    body += "".join("  %s\n" % t for t in S.missing_dst)
                ctype, code = "text/plain; charset=utf-8", 200
            elif path == "/healthz":
                fresh = S.last_ok and time.time() - S.last_ok < max(5 * INTERVAL, 600)
                body = "ok\n" if fresh else ("stale (last ok %.0fs ago)\n" % (time.time() - S.last_ok)
                                             if S.last_ok else "no successful collection yet\n")
                ctype, code = "text/plain", 200 if fresh else 503
            else:
                body, ctype, code = "not found\n", "text/plain", 404
        data = body.encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):
        pass


def loop():
    while True:
        t0 = time.time()
        try:
            collect_once()
        except Exception as e:  # keep serving the last good values
            S.errors[("all", "exception")] = S.errors.get(("all", "exception"), 0) + 1
            print("ERROR collect: %r" % e, file=sys.stderr, flush=True)
        took = time.time() - t0
        if took > INTERVAL:
            print("WARN cycle took %.0fs > interval %ds; raise MM2LAG_INTERVAL or MM2LAG_PARALLEL, "
                  "or narrow MM2LAG_TS_TOPICS" % (took, INTERVAL), file=sys.stderr, flush=True)
        time.sleep(max(1.0, INTERVAL - took))


def main():
    if not SIDES["src"] or not SIDES["dst"]:
        sys.exit("MM2LAG_SRC and MM2LAG_DST must be set (see /etc/mm2-lag-exporter.env)")
    for f in ("kafka-get-offsets.sh", "kafka-console-consumer.sh"):
        if not os.access(os.path.join(KAFKA_BIN, f), os.X_OK):
            sys.exit("ERROR: %s/%s not found or not executable" % (KAFKA_BIN, f))
    if "--once" in sys.argv:
        collect_once()
        if "--twice" in sys.argv:          # second sample so INC / MSG/S / STATUS are filled
            time.sleep(INTERVAL)
            collect_once()
        out = S.table_text + "\n" + S.metrics_text
        if MM2_MODE:
            out += "\n" + ALLOW.describe()
        sys.stdout.write(out)
        return
    print("mm2-lag-exporter on %s:%d  topics=%s  ts_topics=%s (max %d)  interval=%ds%s" %
          (LISTEN, PORT, TOPICS, TS_TOPICS, TS_MAX_TOPICS, INTERVAL,
           "  allowlist=" + ALLOWLIST_SOURCES if MM2_MODE else ""), flush=True)
    threading.Thread(target=loop, daemon=True).start()
    ThreadingHTTPServer((LISTEN, PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()
