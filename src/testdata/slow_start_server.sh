#!/bin/sh
# Stands in for a host too loaded to start the dev server within 5 s: waits, then runs the
# real Temporal CLI (the `real` link beside this script) with the arguments it was given.
sleep 8
exec "$(dirname "$0")/real" "$@"
