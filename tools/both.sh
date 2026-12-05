#!/bin/bash
# usage: tools/both.sh SCRIPT ARGS...   e.g. MODE=fifo tools/both.sh run_stress.sh 5 1000 30
# Runs tools/SCRIPT once per payload variant (_YES, then _NO; built by build_variants.sh) and tags every output line.
# Sequential, not concurrent: both would need the same ports, and sharing the 2 cores would skew the results.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SCRIPT=$1; shift
rc=0
for v in YES NO; do
  RUNSCRIPT="$ROOT/runs/variants/$v/run.sh" BIN="$ROOT/runs/variants/$v/bin/da_proc" \
    "$ROOT/tools/$SCRIPT" "$@" 2>&1 | sed "s/^/[_$v] /"
  [ "${PIPESTATUS[0]}" = 0 ] || rc=1
done
exit $rc
