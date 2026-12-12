# shellcheck shell=bash
# common.sh - shared helpers for the install scripts. Source it, do not run it:
#   . "$ROOT/scripts/lib/common.sh"
#
# Settings (environment):
#   DRY_RUN=1          validate, render and show diffs; write nothing, start nothing
#   YES=1              do not ask before replacing a changed MM2 config/unit
#   INVENTORY=path     inventory file (default inventory/inventory.env)
#   BUILD_DIR=path     where templates are rendered (default build/, a temp dir in dry runs)
#   MM2_SETUP_PREFIX   TESTING ONLY: prefix for every system path (/etc, /opt, ...) so the
#                      scripts can run against a scratch directory without root
#
# Exit codes used by the installers: 0 = OK, 2 = done with warnings, anything else = failed.
set -euo pipefail

ROOT=${ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}
DRY_RUN=${DRY_RUN:-0}
YES=${YES:-0}
PREFIX=${MM2_SETUP_PREFIX:-}
INV=${INVENTORY:-$ROOT/inventory/inventory.env}
WARNED=0     # set by warn(); installers exit 2 when it is 1
CHANGED=0    # set by install_file() when a file was (or, in a dry run, would be) replaced

log()  { printf '== %s\n' "$*"; }
warn() { WARNED=1; printf 'WARN: %s\n' "$*" >&2; }
die()  { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

# fail in a real run, only warn in a dry run (e.g. a broker not reachable from a laptop)
fail_or_warn() { if [ "$DRY_RUN" = 1 ]; then warn "$* (dry run: continuing)"; else die "$*"; fi; }

need_root() {
  [ "$(id -u)" = 0 ] && return 0
  [ -n "$PREFIX" ] && return 0
  [ "$DRY_RUN" = 1 ] && { warn "not root: the dry run only reads what this user can read"; return 0; }
  die "run as root (or try --dry-run first)"
}

# run CMD...: print it in a dry run, run it otherwise
run() { if [ "$DRY_RUN" = 1 ]; then printf 'DRY-RUN: %s\n' "$*"; else "$@"; fi; }

have() { command -v "$1" >/dev/null 2>&1; }

# load_inventory KEY...: source the inventory and require the listed keys to be non-empty
load_inventory() {
  [ -f "$INV" ] || die "missing $INV (cp inventory/inventory.env.example inventory/inventory.env, then fill it in)"
  set -a
  # shellcheck disable=SC1090
  . "$INV"
  set +a
  local k missing=()
  for k in "$@"; do [ -n "${!k:-}" ] || missing+=("$k"); done
  [ ${#missing[@]} = 0 ] || die "inventory $INV: empty or missing: ${missing[*]}"
  if [ -z "${MM2_INV_WARNED:-}" ] && grep -qE '^[^#]*example\.internal' "$INV"; then
    warn "inventory still contains example.internal placeholders: fill in the real hosts"
    export MM2_INV_WARNED=1
  fi
}

# setup_build: pick BUILD_DIR (temp dir in a dry run, so build/ is not touched)
setup_build() {
  if [ -z "${BUILD_DIR:-}" ]; then
    if [ "$DRY_RUN" = 1 ]; then
      BUILD_DIR=$(mktemp -d "${TMPDIR:-/tmp}/mm2-build.XXXXXX")
      # shellcheck disable=SC2064
      trap "rm -rf '$BUILD_DIR'" EXIT
    else
      BUILD_DIR=$ROOT/build
    fi
  fi
  mkdir -p "$BUILD_DIR"
  export BUILD_DIR
}

# render TEMPLATE...: fill templates from the inventory into $BUILD_DIR, fail on leftovers
render() {
  BUILD_DIR=$BUILD_DIR INVENTORY=$INV "$ROOT/scripts/render.sh" "$@" >/dev/null
  local t out
  for t in "$@"; do
    out=$BUILD_DIR/${t%.tmpl}
    [ -s "$out" ] || die "render produced nothing for $t"
    if grep -nE '\$\{[A-Z][A-Z0-9_]*\}' "$out" >&2; then
      die "$out still has \${VARS} (lines above): add them to $INV"
    fi
  done
}

# install_file SRC DST MODE: replace DST only if the content differs.
# Shows a diff, keeps a timestamped backup, sets CHANGED=1. CONFIRM=1 asks first (unless YES=1)
# before replacing or creating; CONFIRM=replace asks only before replacing a live file.
# A "no" leaves the host as it is.
install_file() {
  local src=$1 rel=$2 mode=$3 dst=$PREFIX$2
  if [ -f "$dst" ] && cmp -s "$src" "$dst"; then
    if [ "$(stat -c %a "$dst" 2>/dev/null || echo "$mode")" != "$mode" ]; then
      run chmod "$mode" "$dst"; log "mode set to $mode: $rel"
    fi
    log "unchanged: $rel"
    return 0
  fi
  if [ -f "$dst" ]; then
    printf -- '-- diff %s (live -> new)\n' "$rel"
    diff -u "$dst" "$src" || true
    if [ "${CONFIRM:-0}" != 0 ] && [ "$DRY_RUN" != 1 ] && ! confirm "Replace $rel?"; then
      warn "kept the live $rel (not replaced)"
      return 0
    fi
  else
    printf -- '-- new file %s\n' "$rel"
    if [ "${CONFIRM:-0}" = 1 ] && [ "$DRY_RUN" != 1 ] && ! confirm "Create $rel?"; then   # not for CONFIRM=replace
      warn "did not create $rel"
      return 0
    fi
  fi
  # shellcheck disable=SC2034  # read by the scripts that source this file
  CHANGED=1
  if [ "$DRY_RUN" = 1 ]; then printf 'DRY-RUN: would install %s (mode %s)\n' "$rel" "$mode"; return 0; fi
  if [ -f "$dst" ]; then
    local ts; ts=$(date +%Y%m%d-%H%M%S)
    cp -p "$dst" "$dst.bak.$ts"
    log "backup: $rel.bak.$ts"
  fi
  install -D -m "$mode" "$src" "$dst"
  log "installed: $rel"
}

confirm() {
  [ "$YES" = 1 ] && return 0
  [ -t 0 ] || die "$1 needs an answer but stdin is not a terminal: re-run with --yes"
  local a; read -r -p "$1 [y/N] " a
  [ "$a" = y ] || [ "$a" = Y ]
}

# check_tcp host:port: can this host open a TCP connection to it (5 s timeout)?
check_tcp() {
  local h=${1%:*} p=${1##*:}
  # shellcheck disable=SC2016  # $1/$2 expand in the child bash, on purpose
  timeout 5 bash -c 'exec 3<>"/dev/tcp/$1/$2"' _ "$h" "$p" 2>/dev/null
}

# port_owner_ok PORT UNIT: true if PORT is free or already served by UNIT
port_owner_ok() {
  local port=$1 unit=$2 listening
  have ss || { warn "ss not found: port $port not checked"; return 0; }
  # captured first: with pipefail, "ss | grep -q" can fail on SIGPIPE and look like "port free"
  listening=$(ss -ltn 2>/dev/null | awk '{print $4}' || true)
  grep -qE "[:.]$port\$" <<<"$listening" || return 0
  is_active "$unit"
}

is_active() { have systemctl && systemctl is-active -q "$1"; }
is_enabled() { have systemctl && systemctl is-enabled -q "$1" 2>/dev/null; }

# role_names ROLE: set MM2_UNIT / MM2_CONF for an MM2 role from the inventory.
# They must match what already runs on that host (systemctl list-units | grep -i mm2), or the
# installers would put a SECOND MM2 next to the live one (docs/PROBLEMS-AND-FIXES.md #1).
role_names() {
  local u c
  case $1 in
    msk-main) u=MM2_MAIN_UNIT c=MM2_MAIN_CONF ;;
    msk-logs) u=MM2_LOGS_UNIT c=MM2_LOGS_CONF ;;
    ec2)      u=MM2_EC2_UNIT  c=MM2_EC2_CONF ;;
    *) die "unknown role $1 (msk-main | msk-logs | ec2)" ;;
  esac
  load_inventory "$u" "$c"
  MM2_UNIT=${!u} MM2_CONF=${!c}
  [[ $MM2_UNIT =~ ^[A-Za-z0-9@_.-]+\.service$ ]] || die "$u=$MM2_UNIT: expected a unit name like mm2.service"
  [[ $MM2_CONF =~ ^[A-Za-z0-9_.-]+\.properties$ ]] || die "$c=$MM2_CONF: expected a file name like mm2.properties (in \$KAFKA_HOME/config)"
}

# mm2_units: names of systemd units (any state) whose unit file runs connect-mirror-maker.sh
mm2_units() {
  local d f
  for d in /etc/systemd/system /lib/systemd/system /usr/lib/systemd/system; do
    for f in "$PREFIX$d"/*.service; do
      if [ -f "$f" ] && grep -qs 'connect-mirror-maker' "$f"; then basename "$f"; fi
    done
  done | sort -u
}

# check_single_mm2 UNIT CONF_PATH: refuse to set up UNIT if another MM2 already lives on this
# host (another enabled/active unit, or a running MirrorMaker JVM using a different config).
# Two MM2s on the same topics copy every record twice.
check_single_mm2() {
  local unit=$1 conf=$2 u bad=0 line cfg
  while IFS= read -r u; do
    [ -n "$u" ] && [ "$u" != "$unit" ] || continue
    if is_active "$u" || is_enabled "$u"; then
      printf 'ERROR: %s also runs MirrorMaker on this host (%s)\n' "$u" \
        "$(is_active "$u" && echo active || echo inactive), $(is_enabled "$u" && echo enabled || echo disabled)" >&2
      bad=1
    else
      warn "$u (stopped, disabled) also runs MirrorMaker: remove it if it is not needed"
    fi
  done < <(mm2_units)
  if have pgrep; then
    while IFS= read -r line; do
      [ -n "$line" ] || continue
      cfg=${line##* }
      if [ "$(readlink -f "$cfg" 2>/dev/null || echo "$cfg")" != "$(readlink -f "$conf" 2>/dev/null || echo "$conf")" ]; then
        printf 'ERROR: a MirrorMaker JVM runs with %s (not %s): %s\n' "$cfg" "$conf" "${line%% *}" >&2
        bad=1
      fi
    done < <(pgrep -af 'org[.]apache[.]kafka[.]connect[.]mirror[.]MirrorMaker' 2>/dev/null || true)
  fi
  [ $bad = 0 ] || fail_or_warn "another MM2 is already set up on this host. If it is the same instance, set the role's \
MM2_*_UNIT / MM2_*_CONF in $INV to its unit and config file name; if it is stale, stop and disable it first"
}

# apply_service UNIT CHANGED: enable; restart only if something changed or it is not running
apply_service() {
  local unit=$1 changed=$2 w=''
  [ "$DRY_RUN" = 1 ] && w='would be '
  if [ "$changed" = 1 ]; then run systemctl daemon-reload; fi
  run systemctl enable -q "$unit"
  if [ "$changed" = 1 ]; then
    run systemctl restart "$unit"; log "$unit ${w}restarted (files changed)"
  elif ! is_active "$unit"; then
    run systemctl restart "$unit"; log "$unit ${w}started (was not running)"
  else
    log "$unit running and nothing changed: not restarted"
  fi
}

# wait_metrics URL REGEX TIMEOUT_S: poll until the page has a line matching REGEX
wait_metrics() {
  local url=$1 re=$2 t=$3 i=0 out
  while :; do
    # no curl | grep -q: with pipefail an early grep exit fails the pipeline
    if out=$(curl -sf --max-time 10 "$url" 2>/dev/null) && grep -qE "$re" <<<"$out"; then return 0; fi
    [ "$i" -ge "$t" ] && return 1
    sleep 5; i=$((i + 5))
  done
}

finish() {
  if [ "$WARNED" = 1 ]; then log "RESULT: $1 done with warnings"; exit 2; fi
  log "RESULT: $1 OK"; exit 0
}
