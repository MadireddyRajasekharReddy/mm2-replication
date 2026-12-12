#!/usr/bin/env bash
# install-kafka.sh - install the Apache Kafka binaries that MM2 and the lag exporter use.
# MM2 runs from these binaries (connect-mirror-maker.sh); no Kafka broker is started here.
#
#   sudo scripts/install-kafka.sh [--tgz FILE] [--dry-run]
#
#   --tgz      offline install: use this local kafka_<scala>-<version>.tgz instead of downloading
#              it from archive.apache.org. Checked against KAFKA_SHA512 either way.
#   --dry-run  check everything and print what would happen; change nothing
#
# Inventory keys: KAFKA_VERSION, KAFKA_SCALA_VERSION, KAFKA_SHA512, KAFKA_HOME, JAVA_BIN.
# Layout: the release is unpacked to /opt/kafka_<scala>-<version> and KAFKA_HOME (e.g. /opt/kafka)
# is a symlink to it, so an upgrade is: change the version + checksum, re-run, restart MM2.
# Safe to re-run. It never touches a KAFKA_HOME that is a real directory (an existing manual
# install): it only checks that one. MM2 is never restarted by this script.
# Exit: 0 OK, 2 done with warnings, other = failed.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
. "$ROOT/scripts/lib/common.sh"

usage() { sed -n '2,17p' "$0"; exit 1; }
TGZ=''
while [ $# -gt 0 ]; do
  case $1 in
    --tgz) TGZ=${2:-}; shift ;;
    --tgz=*) TGZ=${1#*=} ;;
    --dry-run) DRY_RUN=1 ;;
    -h|--help) usage ;;
    *) echo "unknown argument: $1"; usage ;;
  esac
  shift
done

log "Kafka binaries$([ "$DRY_RUN" = 1 ] && echo ' (DRY RUN)')"
need_root
load_inventory KAFKA_VERSION KAFKA_SCALA_VERSION KAFKA_SHA512 KAFKA_HOME JAVA_BIN
NAME=kafka_$KAFKA_SCALA_VERSION-$KAFKA_VERSION
URL=${KAFKA_URL:-https://archive.apache.org/dist/kafka/$KAFKA_VERSION/$NAME.tgz}
DEST=$(dirname "$KAFKA_HOME")/$NAME          # /opt/kafka -> /opt/kafka_2.13-3.9.1
WANT_SHA=$(tr -d ' \n' <<<"$KAFKA_SHA512" | tr 'A-F' 'a-f')
[[ $WANT_SHA =~ ^[0-9a-f]{128}$ ]] || die "KAFKA_SHA512 is not a SHA-512 (128 hex characters)"

# ---- java: Kafka 3.9 needs Java 11 or newer (17 recommended)
if out=$("$JAVA_BIN" -version 2>&1); then
  jv=$(grep -oE 'version "[0-9]+' <<<"$out" | grep -oE '[0-9]+$' | head -1 || true)
  log "java: $(grep -m1 version <<<"$out" || echo "$out" | head -1)"
  if [ -n "$jv" ] && [ "$jv" -lt 11 ]; then die "Java $jv is too old for Kafka $KAFKA_VERSION: install Java 17"; fi
else
  fail_or_warn "java not found at JAVA_BIN=$JAVA_BIN (install Java 17, e.g. openjdk-17-jre-headless or java-17-amazon-corretto-headless)"
fi
for t in tar sha512sum; do have "$t" || die "$t not found"; done

# version of an unpacked Kafka directory, from libs/kafka-clients-<version>.jar
kafka_version_of() {
  local j
  for j in "$1"/libs/kafka-clients-*.jar; do
    [ -f "$j" ] || continue
    j=${j##*/kafka-clients-}; printf '%s' "${j%.jar}"; return 0
  done
  return 1
}

# ---- what is there now
H=$PREFIX$KAFKA_HOME
if [ -e "$H" ] && [ ! -L "$H" ]; then
  # a real directory: an existing install we did not create. Check it, never replace it.
  have_v=$(kafka_version_of "$H" || echo unknown)
  [ -x "$H/bin/connect-mirror-maker.sh" ] || die "$KAFKA_HOME exists but has no bin/connect-mirror-maker.sh"
  if [ "$have_v" = "$KAFKA_VERSION" ]; then log "unchanged: $KAFKA_HOME is a manual install of Kafka $have_v"
  else warn "$KAFKA_HOME is a manual install of Kafka $have_v (inventory: $KAFKA_VERSION). Not touched: upgrade it by hand, or move it away and re-run"; fi
  finish "Kafka $have_v in $KAFKA_HOME"
fi

if [ -x "$PREFIX$DEST/bin/connect-mirror-maker.sh" ] && [ "$(kafka_version_of "$PREFIX$DEST" || true)" = "$KAFKA_VERSION" ]; then
  log "unchanged: $DEST (Kafka $KAFKA_VERSION already unpacked)"
else
  # ---- get the release: --tgz file or download; always checksum-verified
  if [ -n "$TGZ" ]; then
    [ -f "$TGZ" ] || die "--tgz $TGZ: no such file"
    SRC=$TGZ
  elif [ "$DRY_RUN" = 1 ]; then
    echo "DRY-RUN: would download $URL, check its SHA-512 and unpack it to $DEST"
    SRC=''
  else
    DL=$(mktemp -d "${TMPDIR:-/tmp}/kafka-dl.XXXXXX")
    # shellcheck disable=SC2064
    trap "rm -rf '$DL'" EXIT
    SRC=$DL/$NAME.tgz
    log "downloading $URL"
    curl -fsSL --max-time 900 -o "$SRC" "$URL" \
      || die "download failed: $URL. Offline host? Copy $NAME.tgz here and re-run with --tgz /path/to/$NAME.tgz"
  fi
  if [ -n "$SRC" ]; then
    got=$(sha512sum "$SRC" | cut -d' ' -f1)
    [ "$got" = "$WANT_SHA" ] || die "$SRC: SHA-512 does not match KAFKA_SHA512 for $NAME: not installing it"
    log "$NAME.tgz: SHA-512 OK"
    first=$(tar tzf "$SRC" 2>/dev/null | head -1 || true)   # || true: head closes the pipe early
    [[ $first == "$NAME/"* ]] || die "$SRC does not unpack to $NAME/ (first entry: ${first:-none})"
    if [ "$DRY_RUN" = 1 ]; then
      echo "DRY-RUN: would unpack it to $DEST"
    else
      mkdir -p "$PREFIX$(dirname "$KAFKA_HOME")"
      tmp=$(mktemp -d "$PREFIX$(dirname "$KAFKA_HOME")/.kafka-unpack.XXXXXX")
      tar xzf "$SRC" -C "$tmp"
      rm -rf "$PREFIX$DEST"
      mv "$tmp/$NAME" "$PREFIX$DEST"
      rmdir "$tmp"
      log "unpacked: $DEST"
    fi
  fi
fi

# ---- point KAFKA_HOME at it (symlink). Keep MM2 configs when switching versions.
# relative link (kafka -> kafka_2.13-3.9.1): the same parent directory, so it also works when
# the directory tree is moved or mounted elsewhere
cur=$(readlink "$H" 2>/dev/null || true)
case $cur in ''|/*) ;; *) cur=$(dirname "$KAFKA_HOME")/$cur ;; esac
if [ "$cur" = "$DEST" ]; then
  log "unchanged: $KAFKA_HOME -> $DEST"
else
  if [ -n "$cur" ] && [ -d "$PREFIX$cur/config" ]; then
    # install-mm2.sh writes the MM2 config into $KAFKA_HOME/config: carry those files over
    for f in "$PREFIX$cur"/config/*.properties; do
      b=${f##*/}
      [ -f "$f" ] && [ ! -f "$PREFIX$DEST/config/$b" ] || continue
      if grep -qs 'connect.mirror\|^clusters *=' "$f"; then
        run cp -p "$f" "$PREFIX$DEST/config/$b"; log "carried over $cur/config/$b"
      fi
    done
  fi
  run ln -sfn "$NAME" "$H"
  log "$KAFKA_HOME -> $DEST$([ -n "$cur" ] && echo " (was $cur)")"
  if [ -n "$cur" ]; then
    warn "Kafka version changed: restart MM2 to use it (read docs/RUNBOOK.md 'Restart MM2 safely' first)"
  fi
fi

# ---- check
if [ "$DRY_RUN" != 1 ]; then
  for f in connect-mirror-maker.sh kafka-get-offsets.sh kafka-console-consumer.sh kafka-topics.sh; do
    [ -x "$H/bin/$f" ] || die "$KAFKA_HOME/bin/$f missing after install"
  done
  log "OK: Kafka $(kafka_version_of "$H") in $KAFKA_HOME"
fi
finish "Kafka $KAFKA_VERSION"
