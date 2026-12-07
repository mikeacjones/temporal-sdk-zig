#!/bin/sh
# Tests that the public-name lister ends quietly when its reader closes the pipe early, as
# `zig build api | head -1` does. Runs the lister given as $1 into `head -n 1`, so stdout is
# the one line head keeps, and prints the lister's exit status on stderr as `exit=<status>`.
# The lister's own stderr goes to stderr too, so a diagnostic makes the expected
# stderr ("exit=0") differ.
#
# Usage: tools/checks/fixtures/api/closed_stdout.sh <lister>
# No -e: a failing lister must still reach the echo that reports its status.
set -u
{ "$1"; echo "exit=$?" >&2; } | head -n 1
