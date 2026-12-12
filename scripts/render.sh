#!/usr/bin/env bash
# render.sh - fill ${VARS} in every *.tmpl file from inventory/inventory.env, write to build/.
#   scripts/render.sh                 # renders all templates
#   scripts/render.sh path/a.tmpl ... # renders only those
# Only variables defined in the inventory are replaced; any other "$" text is left alone
# (MM2 regexes, Prometheus {{ $labels }} etc. are safe).
# INVENTORY=<file> and BUILD_DIR=<dir> override the defaults (inventory/inventory.env, build/).
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
INV=${INVENTORY:-$ROOT/inventory/inventory.env}
[ -f "$INV" ] || { echo "missing $INV (cp inventory/inventory.env.example inventory/inventory.env)"; exit 1; }
OUT=${BUILD_DIR:-$ROOT/build}
mkdir -p "$OUT"
cd "$ROOT"
if [ $# -gt 0 ]; then FILES=("$@"); else mapfile -t FILES < <(find . -name '*.tmpl' -not -path './build/*' | sort); fi
python3 - "$INV" "$OUT" "${FILES[@]}" <<'PY'
import os, re, sys
inv, out, files = sys.argv[1], sys.argv[2], sys.argv[3:]
env = {}
for line in open(inv):
    line = line.split('#', 1)[0].strip() if not line.lstrip().startswith('#') else ''
    if '=' in line:
        k, v = line.split('=', 1)
        env[k.strip()] = v.strip()
missing = set()
def sub(m):
    k = m.group(1)
    if k in env: return env[k]
    if re.fullmatch(r'[A-Z][A-Z0-9_]+', k) and k not in ('labels', 'value'): missing.add(k)
    return m.group(0)
for f in files:
    f = os.path.normpath(f)
    txt = open(f).read()
    res = re.sub(r'\$\{([A-Za-z_][A-Za-z0-9_]*)\}', sub, txt)
    dst = os.path.join(out, f[:-5] if f.endswith('.tmpl') else f)
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    open(dst, 'w').write(res)
    if os.access(f, os.X_OK): os.chmod(dst, 0o755)
    print('rendered', dst)
if missing:
    print('WARNING: not in inventory (left as-is):', ', '.join(sorted(missing)))
PY
