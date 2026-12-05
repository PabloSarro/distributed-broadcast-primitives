#!/bin/bash
# usage: tools/build_variants.sh
# Builds the two M2 payload variants with the template's strict flags (-Werror ...) into runs/variants/:
#   YES (RELAY_STORES_PAYLOADS=0): relayers regenerate payloads from seq;  NO (=1): relayers store payload bytes.
# Each gets its own run.sh + bin/da_proc, so RUNSCRIPT=runs/variants/X/run.sh (stress.py) and BIN=.../bin/da_proc work.
# The template build (template_cpp/bin) is untouched.
set -e
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# Same warning flags as template_cpp/CMakeLists.txt (GNU), release -O3 -DNDEBUG.
FLAGS="-std=c++17 -O3 -DNDEBUG -Werror -Wall -Wconversion -Wfloat-equal -Wpedantic -Wpointer-arith -Wswitch-default \
-Wpacked -Wextra -Winvalid-pch -Wmissing-field-initializers -Wunreachable-code -Wcast-align -Wcast-qual \
-Wdisabled-optimization -Wformat=2 -Wformat-nonliteral -Wuninitialized -Wformat-security -Wformat-y2k -Winit-self \
-Wmissing-declarations -Wmissing-include-dirs -Wredundant-decls -Wstrict-overflow=5 -Wundef -Wno-unused \
-Wctor-dtor-privacy -Wsign-promo -Woverloaded-virtual -Wold-style-cast -Wlogical-op -Wstrict-null-sentinel -Wnoexcept"
for v in YES NO; do
  d="$ROOT/runs/variants/$v"; mkdir -p "$d/bin"
  cp "$ROOT/template_cpp/run.sh" "$d/run.sh"
  store=0; [ "$v" = NO ] && store=1
  g++ $FLAGS -DRELAY_STORES_PAYLOADS=$store -I"$ROOT/template_cpp/src/include" "$ROOT/template_cpp/src/src/main.cpp" \
    -pthread -o "$d/bin/da_proc"
  echo "built _$v: $d/bin/da_proc"
done
