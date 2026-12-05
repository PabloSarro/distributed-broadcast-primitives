#!/bin/bash
# Self-check for validate_fifo.py: one good 3-process run and handmade bad logs that must fail.
# usage: tools/test_validate_fifo.sh
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
T="$(mktemp -d)"; trap 'rm -rf "$T"' EXIT
fails=0

# case NAME EXPECTED_EXIT CRASHED P1 P2 P3   (m = 2, outputs given with \n escapes)
case_() {
  local name=$1 want=$2 crashed=$3; shift 3
  local d="$T/$name"; mkdir -p "$d"
  printf '1 localhost 11001\n2 localhost 11002\n3 localhost 11003\n' > "$d/hosts"
  echo 2 > "$d/config"
  local i=1; for out in "$@"; do printf "$out" > "$d/proc0$i.output"; i=$((i + 1)); done
  python3 "$ROOT/tools/validate_fifo.py" "$d" --crashed $crashed >/dev/null; local got=$?
  if [ "$got" = "$want" ]; then echo "ok   $name"; else echo "FAIL $name (exit $got, want $want)"; fails=$((fails + 1)); fi
}

ALL='d 1 1\nd 1 2\nd 2 1\nd 2 2\nd 3 1\nd 3 2\n'
case_ good          0 "" "b 1\nb 2\n$ALL" "b 1\nb 2\n$ALL" "b 1\nb 2\n$ALL"
case_ good_crash    0 3  "b 1\nb 2\nd 1 1\nd 1 2\nd 2 1\nd 2 2\nd 3 1\n" "b 1\nb 2\nd 1 1\nd 1 2\nd 2 1\nd 2 2\nd 3 1\n" "b 1\nb 2\nb 3\nd 3 1\n"
case_ gap           1 "" "b 1\nb 2\nd 1 1\nd 1 2\nd 2 2\nd 3 1\nd 3 2\n" "b 1\nb 2\n$ALL" "b 1\nb 2\n$ALL"
case_ out_of_order  1 "" "b 1\nb 2\nd 1 2\nd 1 1\nd 2 1\nd 2 2\nd 3 1\nd 3 2\n" "b 1\nb 2\n$ALL" "b 1\nb 2\n$ALL"
case_ duplicate     1 "" "b 1\nb 2\n${ALL}d 3 2\n" "b 1\nb 2\n$ALL" "b 1\nb 2\n$ALL"
case_ creation      1 3  "b 1\nb 2\nd 1 1\nd 1 2\nd 2 1\nd 2 2\nd 3 1\n" "b 1\nb 2\nd 1 1\nd 1 2\nd 2 1\nd 2 2\nd 3 1\n" ""
case_ agreement     1 3  "b 1\nb 2\nd 1 1\nd 1 2\nd 2 1\nd 2 2\n" "b 1\nb 2\nd 1 1\nd 1 2\nd 2 1\nd 2 2\n" "b 1\nd 3 1\n"
case_ partial_line  1 "" "b 1\nb 2\n$ALL" "b 1\nb 2\n$ALL" "b 1\nb 2\nd 1 1\nd 1 2\nd 2 1\nd 2 2\nd 3 1\nd 3"
case_ bad_b_order   1 "" "b 2\nb 1\n$ALL" "b 1\nb 2\n$ALL" "b 1\nb 2\n$ALL"
case_ incomplete    1 "" "b 1\nb 2\n$ALL" "b 1\nb 2\n$ALL" "b 1\nb 2\nd 1 1\nd 1 2\nd 2 1\nd 2 2\nd 3 1\n"

[ "$fails" = 0 ] && echo "all validator self-checks passed" || { echo "$fails self-check(s) failed"; exit 1; }
