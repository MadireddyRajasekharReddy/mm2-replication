#!/usr/bin/env bash
# mm2-partition-lag.sh - per-partition MirrorMaker 2 lag monitor (source MSK vs target MSK)
#
# For every partition, each interval prints:
#   source/target end offset, offset increase since last interval, msg/s,
#   timestamp of the LAST message on each side (local TZ), and
#   time lag = source last-msg ts - target last-msg ts.
# Offsets are NOT compared across clusters (MM2 started at "latest", so they differ);
# lag is based on record timestamps, which MM2 copies unchanged.
#
# Usage:
#   sudo ./mm2-partition-lag.sh [-t topic1,topic2] [-i seconds] [-s SRC] [-d DST]
#                               [-b kafka_bin] [-T consumer_timeout_s] [-L ok_lag_s]
#                               [-P max_parallel] [-o csv_file] [-1]
#   -1  run one sample and exit (rates need two samples, so they show "-")
#
# !! Run ONE copy at a time, in the foreground or under tmux. Five forgotten background
# !! copies pushed the logs host to load 110 (docs/PROBLEMS-AND-FIXES.md #4).
# !! For long runs use -i 300 -P 4, or better the Prometheus lag exporter.
set -uo pipefail

TOPICS="app.logs.topic-b"
INTERVAL=60
SRC="${SOURCE_ONE_BROKER:-}"     # or -s; set from inventory/inventory.env
DST="${TARGET_ONE_BROKER:-}" # or -d
KAFKA_BIN="/opt/kafka/bin"
CONSUMER_TIMEOUT=20      # seconds to wait for the last message of one partition
OK_LAG=60                # lag (s) at or below this counts as OK
MAX_PAR=16               # max parallel console consumers (each one is a JVM)
CSV="/tmp/mm2-partition-lag.csv"
ONCE=0

while getopts "t:i:s:d:b:T:L:P:o:1h" opt; do
  case $opt in
    t) TOPICS=$OPTARG ;;      i) INTERVAL=$OPTARG ;;
    s) SRC=$OPTARG ;;         d) DST=$OPTARG ;;
    b) KAFKA_BIN=$OPTARG ;;   T) CONSUMER_TIMEOUT=$OPTARG ;;
    L) OK_LAG=$OPTARG ;;      P) MAX_PAR=$OPTARG ;;
    o) CSV=$OPTARG ;;         1) ONCE=1 ;;
    h|*) sed -n '2,17p' "$0"; exit 0 ;;
  esac
done

[ -n "$SRC" ] && [ -n "$DST" ] || { echo "set -s SRC -d DST (or source inventory/inventory.env first)"; exit 1; }
export TZ=${TZ:-UTC}
export KAFKA_HEAP_OPTS="${KAFKA_HEAP_OPTS:--Xms64m -Xmx256m}"
IFS=',' read -r -a TOPIC_LIST <<< "$TOPICS"

GET_OFFSETS="$KAFKA_BIN/kafka-get-offsets.sh"
CONSUMER="$KAFKA_BIN/kafka-console-consumer.sh"
for f in "$GET_OFFSETS" "$CONSUMER"; do
  [[ -x $f ]] || { echo "ERROR: $f not found or not executable" >&2; exit 1; }
done

if [[ ! -s $CSV ]]; then
  echo "time_ist,epoch_s,topic,partition,src_end,src_delta,src_rate,src_last_ts_ms,dst_end,dst_delta,dst_rate,dst_last_ts_ms,lag_s,status" > "$CSV"
fi

declare -A PREV_OFF PREV_MS   # key: side|topic|partition  /  side|topic

# ---------- helpers ----------
now_ms() { date +%s%3N; }

fmt_ts() {   # epoch ms -> HH:MM:SS local (with date if not today)
  local ms=$1
  [[ -z $ms || $ms == - ]] && { echo "-"; return; }
  local s=$((ms / 1000)) d today
  printf -v d '%(%Y-%m-%d)T' "$s"; printf -v today '%(%Y-%m-%d)T' -1
  if [[ $d == "$today" ]]; then printf '%(%H:%M:%S)T' "$s"; else printf '%(%m-%d %H:%M:%S)T' "$s"; fi
}

fmt_dur() {  # seconds -> 1h02m03s
  local s=$1
  [[ -z $s || $s == - ]] && { echo "-"; return; }
  local neg=""; (( s < 0 )) && { neg="-"; s=$(( -s )); }
  if   (( s >= 86400 )); then printf '%s%dd%02dh%02dm' "$neg" $((s/86400)) $((s%86400/3600)) $((s%3600/60))
  elif (( s >= 3600 ));  then printf '%s%dh%02dm%02ds' "$neg" $((s/3600)) $((s%3600/60)) $((s%60))
  elif (( s >= 60 ));    then printf '%s%dm%02ds' "$neg" $((s/60)) $((s%60))
  else printf '%s%ds' "$neg" "$s"; fi
}

fmt_rate() { # tenths of msg/s -> "123.4"
  [[ -z $1 || $1 == - ]] && { echo "-"; return; }
  printf '%d.%d' $(($1 / 10)) $(($1 % 10))
}

# parse "topic:partition:offset" lines (topic may contain dots but not colons) -> "partition offset"
parse_offsets() {
  awk -F: -v t="$1" 'NF>=3 && $(NF-2)==t && $(NF-1) ~ /^[0-9]+$/ && $NF ~ /^[0-9]+$/ {print $(NF-1), $NF}'
}

# parse console-consumer output -> epoch ms of the record (CreateTime or LogAppendTime)
parse_ts() {
  grep -m1 -oE '(CreateTime|LogAppendTime):[0-9]+' | cut -d: -f2
}

# read the record at offset (end-1) of one partition and write its timestamp to $out
fetch_last_ts() {
  local bs=$1 topic=$2 p=$3 end=$4 out=$5
  if (( end <= 0 )); then echo "" > "$out"; return; fi
  timeout $((CONSUMER_TIMEOUT + 30)) "$CONSUMER" --bootstrap-server "$bs" --topic "$topic" \
    --partition "$p" --offset $((end - 1)) --max-messages 1 --timeout-ms $((CONSUMER_TIMEOUT * 1000)) \
    --property print.timestamp=true --property print.key=false --property print.value=false \
    2>/dev/null | parse_ts > "$out"
}

nd() { [[ $1 == - ]] || printf '%s' "$1"; }   # "-" -> empty (for CSV)

throttle() { while (( $(jobs -rp | wc -l) >= MAX_PAR )); do wait -n 2>/dev/null || sleep 0.2; done; }

# ---------- one sample ----------
sample() {
  local work; work=$(mktemp -d /tmp/mm2pl.XXXXXX)
  local topic side bs

  # 1) end offsets, both clusters, all topics in parallel
  for topic in "${TOPIC_LIST[@]}"; do
    for side in src dst; do
      [[ $side == src ]] && bs=$SRC || bs=$DST
      (
        t0=$(now_ms)
        timeout 60 "$GET_OFFSETS" --bootstrap-server "$bs" --topic "$topic" --time -1 2>"$work/err.$side.$topic" \
          | parse_offsets "$topic" > "$work/off.$side.$topic"
        t1=$(now_ms); echo $(( (t0 + t1) / 2 )) > "$work/ms.$side.$topic"
      ) &
    done
  done
  wait

  # 2) last-message timestamp of every partition, in parallel
  local p end
  for topic in "${TOPIC_LIST[@]}"; do
    for side in src dst; do
      [[ $side == src ]] && bs=$SRC || bs=$DST
      while read -r p end; do
        throttle
        fetch_last_ts "$bs" "$topic" "$p" "$end" "$work/ts.$side.$topic.$p" &
      done < "$work/off.$side.$topic"
    done
  done
  wait

  # 3) report
  local now_s; now_s=$(date +%s)
  local hdr
  printf -v hdr '%-4s | %14s %10s %9s %-14s | %14s %10s %9s %-14s | %10s  %s' \
    P SRC_END SRC_+INC SRC_MSG/S SRC_LAST_IST DST_END DST_+INC DST_MSG/S DST_LAST_IST LAG STATUS
  echo
  printf '==== %(%Y-%m-%d %H:%M:%S %Z)T ====\n' "$now_s"

  for topic in "${TOPIC_LIST[@]}"; do
    local -A S_END=() D_END=()
    local all_p
    [[ -s $work/off.src.$topic ]] || echo "  ! no source offsets for $topic: $(head -c 300 "$work/err.src.$topic" 2>/dev/null)"
    [[ -s $work/off.dst.$topic ]] || echo "  ! no target offsets for $topic: $(head -c 300 "$work/err.dst.$topic" 2>/dev/null)"
    while read -r p end; do S_END[$p]=$end; done < "$work/off.src.$topic"
    while read -r p end; do D_END[$p]=$end; done < "$work/off.dst.$topic"
    all_p=$(printf '%s\n' "${!S_END[@]}" "${!D_END[@]}" | grep -E '^[0-9]+$' | sort -n | uniq)

    local s_ms d_ms s_el d_el
    s_ms=$(cat "$work/ms.src.$topic" 2>/dev/null); d_ms=$(cat "$work/ms.dst.$topic" 2>/dev/null)
    s_el=""; d_el=""
    [[ -n ${PREV_MS[src|$topic]:-} && -n $s_ms ]] && s_el=$(( s_ms - PREV_MS[src|$topic] ))
    [[ -n ${PREV_MS[dst|$topic]:-} && -n $d_ms ]] && d_el=$(( d_ms - PREV_MS[dst|$topic] ))

    echo "Topic: $topic   (src=${SRC%%.*}  dst=${DST%%.*})"
    echo "$hdr"
    printf '%s\n' "$(printf '%.0s-' {1..150})"

    local tot_se=0 tot_de=0 tot_sd=0 tot_dd=0 tot_sr=0 tot_dr=0 have_rate=0 max_lag="" n_bad=0
    for p in $all_p; do
      local se=${S_END[$p]:-} de=${D_END[$p]:-}
      local sts dts sd="-" dd="-" sr="-" dr="-" lag="-" status
      sts=$(cat "$work/ts.src.$topic.$p" 2>/dev/null); dts=$(cat "$work/ts.dst.$topic.$p" 2>/dev/null)

      if [[ -n $se && -n ${PREV_OFF[src|$topic|$p]:-} ]]; then
        sd=$(( se - PREV_OFF[src|$topic|$p] ))
        [[ -n $s_el ]] && (( s_el > 0 )) && sr=$(( sd * 10000 / s_el ))
      fi
      if [[ -n $de && -n ${PREV_OFF[dst|$topic|$p]:-} ]]; then
        dd=$(( de - PREV_OFF[dst|$topic|$p] ))
        [[ -n $d_el ]] && (( d_el > 0 )) && dr=$(( dd * 10000 / d_el ))
      fi
      if [[ -n $sts && -n $dts ]]; then
        lag=$(( (sts - dts) / 1000 )); (( lag < 0 )) && lag=0
      fi

      # status
      if [[ -z $se ]]; then status="SRC MISSING"
      elif [[ -z $de ]]; then status="DST MISSING (partition not on target)"
      elif [[ -z $sts ]]; then status="NO SRC MSG"
      elif [[ -z $dts ]]; then status="NO DST MSG"
      elif [[ $sd != - && $dd != - ]] && (( sd == 0 && dd == 0 )); then
        if (( lag <= OK_LAG )); then status="IDLE"; else status="STALLED (dst not moving)"; fi
      elif (( lag <= OK_LAG )); then status="OK"
      elif [[ $sr == - || $dr == - ]]; then status="LAGGING (rate after next sample)"
      elif (( dr * 100 > sr * 105 )); then status="CATCHING UP"
      else status="FALLING BEHIND"; fi

      printf '%-4s | %14s %10s %9s %-14s | %14s %10s %9s %-14s | %10s  %s\n' \
        "$p" "${se:--}" "$sd" "$(fmt_rate "$sr")" "$(fmt_ts "$sts")" \
        "${de:--}" "$dd" "$(fmt_rate "$dr")" "$(fmt_ts "$dts")" "$(fmt_dur "$lag")" "$status"

      echo "$(printf '%(%Y-%m-%d %H:%M:%S)T' "$now_s"),$now_s,$topic,$p,${se},$(nd "$sd"),$( [[ $sr == - ]] || fmt_rate "$sr"),${sts},${de},$(nd "$dd"),$( [[ $dr == - ]] || fmt_rate "$dr"),${dts},$(nd "$lag"),$status" >> "$CSV"

      [[ -n $se ]] && tot_se=$(( tot_se + se ))
      [[ -n $de ]] && tot_de=$(( tot_de + de ))
      [[ $sd != - ]] && { tot_sd=$(( tot_sd + sd )); have_rate=1; }
      [[ $dd != - ]] && tot_dd=$(( tot_dd + dd ))
      [[ $sr != - ]] && tot_sr=$(( tot_sr + sr ))
      [[ $dr != - ]] && tot_dr=$(( tot_dr + dr ))
      [[ $lag != - ]] && { [[ -z $max_lag ]] || (( lag > max_lag )); } && max_lag=$lag
      [[ $status == OK || $status == IDLE ]] || n_bad=$(( n_bad + 1 ))

      [[ -n $se ]] && PREV_OFF[src|$topic|$p]=$se
      [[ -n $de ]] && PREV_OFF[dst|$topic|$p]=$de
    done
    [[ -n $s_ms ]] && PREV_MS[src|$topic]=$s_ms
    [[ -n $d_ms ]] && PREV_MS[dst|$topic]=$d_ms

    printf '%s\n' "$(printf '%.0s-' {1..150})"
    local tsd="-" tdd="-" tsr="-" tdr="-" summary
    (( have_rate )) && { tsd=$tot_sd; tdd=$tot_dd; tsr=$(fmt_rate $tot_sr); tdr=$(fmt_rate $tot_dr); }
    if (( n_bad == 0 )); then summary="all partitions OK/IDLE"; else summary="$n_bad partition(s) need attention"; fi
    printf '%-4s | %14s %10s %9s %-14s | %14s %10s %9s %-14s | %10s  %s\n' \
      TOT "$tot_se" "$tsd" "$tsr" "" "$tot_de" "$tdd" "$tdr" "max lag ->" "$(fmt_dur "${max_lag:--}")" "$summary"
    unset S_END D_END
  done
  rm -rf "$work"
}

trap 'echo; echo "stopped. history: $CSV"; jobs -p | xargs -r kill 2>/dev/null; exit 0' INT TERM

echo "MM2 per-partition lag monitor | topics: ${TOPIC_LIST[*]} | interval ${INTERVAL}s | CSV: $CSV"
echo "Rates (msg/s, +INC) appear from the 2nd sample. LAG = src last-msg ts - dst last-msg ts."
while :; do
  start=$(date +%s)
  sample
  (( ONCE )) && break
  took=$(( $(date +%s) - start ))
  sleep $(( INTERVAL > took ? INTERVAL - took : 1 ))
done
