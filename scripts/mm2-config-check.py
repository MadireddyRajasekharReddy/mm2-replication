#!/usr/bin/env python3
"""
mm2-config-check.py - sanity-check an MM2 .properties allow list before deploying it.

  python3 scripts/mm2-config-check.py build/mm2/msk-main/mm2.properties
  python3 scripts/mm2-config-check.py mm2.properties --source-topics topics.txt

Checks
  * parses <src>-><dst>.topics / .topics.exclude exactly like Java Properties
    (line continuations, "\\\\." -> "\\.")
  * every entry compiles as a regex, no duplicates, no unescaped dots
    (an unescaped "." matches ANY character, so "a.b" would also copy "a_b")
  * with --source-topics FILE (output of kafka-topics.sh --list on the SOURCE):
      - source topics NOT covered by the allow list (new topics that will be skipped -
        this is how new CDC table topics were missed on the ec2 pipeline)
      - allow-list entries that match NO source topic (typo or deleted topic)
Python 3 standard library only. Exit code 1 if an error was found.
"""
import argparse
import re
import sys


def load_properties(path):
    props, buf = {}, ''
    for raw in open(path, encoding='utf-8'):
        line = raw.rstrip('\n')
        if not buf and line.lstrip().startswith(('#', '!')):
            continue
        stripped = line.lstrip() if buf else line
        # a line ending in an odd number of backslashes continues
        trail = len(stripped) - len(stripped.rstrip('\\'))
        if trail % 2 == 1:
            buf += stripped[:-1]
            continue
        buf += stripped
        if buf.strip():
            m = re.match(r'\s*([^=:\s]+)\s*[=:]\s*(.*)$', buf)
            if m:
                key, val = m.group(1), m.group(2)
                val = re.sub(r'\\(.)', lambda x: x.group(1), val)  # Java unescape
                props[key] = val
        buf = ''
    return props


def split_list(v):
    return [x.strip() for x in v.split(',') if x.strip()]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('properties')
    ap.add_argument('--source-topics', help='file with one source topic name per line')
    a = ap.parse_args()
    props = load_properties(a.properties)
    errors = 0
    flows = [k[:-len('.topics')] for k in props if k.endswith('.topics') and '->' in k]
    if not flows:
        print('no <src>-><dst>.topics key found'); return 1
    for flow in flows:
        if props.get(flow + '.enabled', 'false').lower() != 'true':
            continue
        inc = split_list(props[flow + '.topics'])
        exc = split_list(props.get(flow + '.topics.exclude', ''))
        print('flow %s: %d allow-list entries, %d exclude patterns, tasks.max=%s'
              % (flow, len(inc), len(exc), props.get('tasks.max', '?')))
        seen, pats = set(), []
        for e in inc:
            if e in seen:
                print('  ERROR duplicate entry:', e); errors += 1
            seen.add(e)
            if re.search(r'(?<!\\)\.', e) and not re.search(r'[*+?\[\]()|]', e):
                print('  WARN unescaped "." (matches any char):', e)
            try:
                pats.append((e, re.compile(e)))
            except re.error as ex:
                print('  ERROR bad regex %r: %s' % (e, ex)); errors += 1
        xpats = []
        for e in exc:
            try:
                xpats.append(re.compile(e))
            except re.error as ex:
                print('  ERROR bad exclude regex %r: %s' % (e, ex)); errors += 1
        if a.source_topics:
            topics = [t.strip() for t in open(a.source_topics) if t.strip()]
            used, missing = set(), []
            for t in topics:
                if any(x.fullmatch(t) for x in xpats):
                    continue
                hit = [e for e, p in pats if p.fullmatch(t)]
                used.update(hit)
                if not hit:
                    missing.append(t)
            unused = [e for e, _ in pats if e not in used]
            print('  source topics: %d, covered: %d, NOT covered: %d'
                  % (len(topics), len(topics) - len(missing), len(missing)))
            for t in missing:
                print('    not copied:', t)
            print('  allow-list entries matching no source topic: %d' % len(unused))
            for e in unused:
                print('    no match:', e)
    print('OK' if not errors else '%d error(s)' % errors)
    return 1 if errors else 0


if __name__ == '__main__':
    sys.exit(main())
