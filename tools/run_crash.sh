#!/bin/bash
# usage: tools/run_crash.sh P M KILL_AFTER WAIT ID...   (Milestone 2)
# Starts P processes (config M), SIGTERMs the given ids after KILL_AFTER seconds (mid-broadcast if M is large),
# lets the rest run WAIT more seconds, SIGTERMs all and validates with validate_fifo.py --crashed ID...
# Exercises the crash path (lazy relay after the origin goes silent), which random stress runs rarely hit.
# BIN=path overrides the binary.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
P=$1; M=$2; KILL=$3; WAIT=$4; shift 4; IDS=("$@")
LOGS="$ROOT/runs/$(date +%Y%m%d-%H%M%S)-crash-p$P-m$M"
mkdir -p "$LOGS"
for i in $(seq 1 "$P"); do echo "$i localhost $((11000 + i))"; done > "$LOGS/hosts"
echo "$M" > "$LOGS/config"
pids=()
for i in $(seq 1 "$P"); do
  "${BIN:-$ROOT/template_cpp/bin/da_proc}" --id "$i" --hosts "$LOGS/hosts" --output "$LOGS/proc$(printf %02d "$i").output" "$LOGS/config" \
    >/dev/null 2>"$LOGS/proc$(printf %02d "$i").stderr" &
  pids+=($!)
done
sleep "$KILL"
for id in "${IDS[@]}"; do kill -TERM "${pids[$((id - 1))]}"; done
sleep "$WAIT"
kill -TERM "${pids[@]}" 2>/dev/null
wait
python3 "$ROOT/tools/validate_fifo.py" "$LOGS" --crashed "${IDS[@]}"
