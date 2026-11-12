#!/usr/bin/env bash
set -uo pipefail
DIR="$(cd "$(dirname "$0")" && pwd)"
sel=("$@")
pass=0; fail=0
for f in "$DIR"/[0-9][0-9]-*.sh; do
    id="$(basename "$f" | cut -c1-2)"
    if [ "${#sel[@]}" -gt 0 ] && [[ ! " ${sel[*]} " =~ " $id " ]]; then continue; fi
    if bash "$f"; then pass=$((pass + 1)); else fail=$((fail + 1)); fi
    sleep 15
done
printf '\nDrill: %d PASS · %d FAIL — chi tiết: Doc/drills/results.md\n' "$pass" "$fail"
[ "$fail" = 0 ]
