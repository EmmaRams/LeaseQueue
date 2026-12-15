#!/bin/sh
set -eu
: "${TLC_JAR:?Set TLC_JAR to the absolute path of tla2tools.jar}"
mkdir -p results
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cp spec/*.cfg spec/Lease.tla "$tmp/"
for model in fence_only safe; do
    out="results/tlc-$model.txt"
    status=0
    (cd "$tmp"; java -XX:+UseParallelGC -Xmx512m -cp "$TLC_JAR" tlc2.TLC -workers 1 -seed 16 -config "$model.cfg" Lease.tla) > "$out" 2>&1 || status=$?
    if [ "$model" = fence_only ]; then
        test "$status" -ne 0 && grep -Fq 'Invariant AtMostOnce is violated' "$out" || { cat "$out"; exit 1; }
    else
        test "$status" -eq 0 && grep -Fq 'No error has been found' "$out" || { cat "$out"; exit 1; }
    fi
    grep -E 'violated|No error|states generated' "$out"
done
