#!/usr/bin/env bash
# Runs scripts/machine-watch-test.sh with every sampler starting 4 s late, as on a runner too
# loaded to schedule it: the factory's Mac mini at load ~20 saw case (a)'s sampler take no sample
# within the 2 s wait plus report's own 2 s. Every case must then still pass, which it does only
# when each case waits on the sampler's own progress rather than on a fixed time.
#
# Usage: bash scripts/machine-watch-late-sampler-test.sh
set -uo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
name=machine-watch-late-sampler-test

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
real_bash=$(command -v bash)
# A bash on PATH that sleeps before running a sampler; exec keeps the PID start recorded.
# shellcheck disable=SC2016 # expanded by the stand-in
printf '#!/bin/sh\n[ "$2" = sampler ] && sleep 4\nexec "%s" "$@"\n' "$real_bash" >"$work/bash"
chmod +x "$work/bash"
status=0
out=$(PATH="$work:$PATH" "$real_bash" "$root/scripts/machine-watch-test.sh" 2>&1) || status=$?
if [ "$status" -ne 0 ]; then
  printf '%s\n' "$out"
  echo "$name: machine-watch-test.sh failed with every sampler 4 s late (exit $status)"
  exit 1
fi
echo "$name: ok"
