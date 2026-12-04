#!/usr/bin/env bash
# Reproduces the stall of 'worker deployment: a pinned run stays on its version across a rollout,
# an auto-upgrade run moves' (src/testing.zig): the routing change of deployment "rollout" stays
# in_progress until awaitRouting gives up after 30 s.
#
# The cause is in the Temporal dev server (1.32.2): its deployment workflow can continue as new
# while a propagation-complete signal is already held by a blocked Select (workflow.go,
# `!HasPending() && processingSignals == 0`), and the signal is lost. The version workflows have
# finished propagating, but the deployment still tracks the revision, so routing_update never
# leaves in_progress. The window lies inside any setCurrentVersion that demotes a previous current
# version, so no ordering of the test's calls avoids it. awaitRouting (src/testing.zig) therefore
# also returns once the routing is the one the test set and no version workflow the change touched
# has anything of the propagation pending; with only the routing_update check it stalls here.
# The race is narrow, so it shows only with many runs at once under CPU load. With the old wait, at
# 20 at a time with 16 burners on a 16-core aarch64 Linux host (musl, Debug), 1 run in 640 of the
# test as first written stalled, and about 1 in 25 once it also waited after its first change.
#
# The script runs `zig build test -Dtest-filter=<filter> --verbose` once, which builds the unit
# test binary with only the matching tests and runs it, and takes the binary's path from the
# verbose output (with a second filter that matches no test, so the run is never cached). It then
# starts <burners> CPU burners (perl loops that alternate random busy and idle bursts) and runs
# that same binary <runs>
# times, <parallel> at a time, each under scripts/run-with-hang-dump.sh with a limit of
# <limit> seconds, and stops the burners it started, by PID, on every exit. Before it starts any
# burner it asks the binary for its test names (the test runner's query_test_metadata message), and
# stops if none contains the filter: a filter that matches no test still builds a binary, which
# runs only the unnamed tests and passes, and would count as a pass every time. It sorts every run
# into one of:
#   pass         the binary exited 0
#   lost-signal  awaitRouting timed out and logPropagation shows the lost-signal pattern: the
#                deployment workflow still running and no pending activity in it or in any
#                version workflow, so nothing is left that could finish the routing change
#   stall        awaitRouting timed out with some other logPropagation output
#   fail         any other failure, including a run killed at the limit
# and keeps the output of every run that did not pass in <outdir>.
#
# Usage: scripts/repro-rollout-routing.sh [-n runs] [-p parallel] [-b burners] [-l limit]
#                                         [-o outdir] [-f filter] [-- zig build options...]
#   -n runs      runs of the test binary (default 500)
#   -p parallel  runs at once (default 20)
#   -b burners   CPU burners while the runs go (default: the number of CPUs)
#   -l limit     seconds a run may take before it is killed (default 600)
#   -o outdir    where to keep failing runs' output (default: a new directory under $TMPDIR)
#   -f filter    the test filter (default: the rollout test)
#   options after -- go to the zig build command, for example -- -Doptimize=ReleaseSafe
# Exits 0 when every run passed, 1 when any did not, and 2 on bad arguments, when the build
# printed no test binary to run, or when the filter matched no test in it.
set -uo pipefail

runs=500
parallel=20
burners=$(sysctl -n hw.ncpu 2>/dev/null || nproc 2>/dev/null || echo 4)
limit=600
outdir=
filter="worker deployment: a pinned run stays on its version across a rollout, an auto-upgrade run moves"

usage() {
  # The usage block runs from "# Usage:" to the last line of the header comment.
  awk '/^# Usage:/ { p = 1 } p && !/^#/ { exit } p' "$0" | sed 's/^# \{0,1\}//' >&2
  exit 2
}
number() { case $2 in '' | *[!0-9]*) echo "repro-rollout-routing: $1 must be a number, got '$2'" >&2; exit 2 ;; esac; }

while [ $# -gt 0 ]; do
  case $1 in
    -n) number -n "${2-}"; runs=$2; shift 2 ;;
    -p) number -p "${2-}"; parallel=$2; shift 2 ;;
    -b) number -b "${2-}"; burners=$2; shift 2 ;;
    -l) number -l "${2-}"; limit=$2; shift 2 ;;
    -o) [ $# -ge 2 ] || usage; outdir=$2; shift 2 ;;
    -f) [ $# -ge 2 ] || usage; filter=$2; shift 2 ;;
    --) shift; break ;;
    *) usage ;;
  esac
done
[ "$runs" -gt 0 ] && [ "$parallel" -gt 0 ] && [ "$limit" -gt 0 ] || usage

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root" || exit 2
[ -n "$outdir" ] || outdir=$(mktemp -d "${TMPDIR:-/tmp}/repro-rollout-routing.XXXXXX")
mkdir -p "$outdir" || exit 2

echo "repro-rollout-routing: building with zig build test -Dtest-filter=\"$filter\" $*"
# Zig skips a test run whose inputs it has seen pass, and then prints no command for it. A
# second filter that no test name contains makes the inputs new on every call.
nonce="repro-rollout-routing nonce $(date +%s)-$$"
zig build test "-Dtest-filter=$filter" "-Dtest-filter=$nonce" --verbose "$@" >"$outdir/build.txt" 2>&1
build_status=$?
# The runner's line is "info(verbose): ./.zig-cache/o/<hash>/test --hang-report=... --listen=-".
bin=$(sed -n 's#^info(verbose): \(.*/o/[0-9a-f]*/test\) --hang-report.*#\1#p' "$outdir/build.txt" | head -1)
if [ -z "$bin" ] || [ ! -x "$bin" ]; then
  echo "repro-rollout-routing: the build printed no unit test binary to run; see $outdir/build.txt" >&2
  exit 2
fi
case $bin in /*) ;; *) bin=$root/${bin#./} ;; esac

# The test names the binary holds, one per line, from the runner's own protocol (std.zig.Client
# and std.zig.Server): a query_test_metadata message (tag 4), the test_metadata reply (tag 3),
# then exit (tag 0). Every message is a little-endian u32 tag and u32 body length, then the body.
list_tests() {
  perl -e '
    use strict; use IPC::Open2;
    $SIG{PIPE} = "IGNORE";
    my $pid = open2(my $out, my $in, $ARGV[0], "--listen=-") or exit 1;
    # The reply needs no test to run; a binary that sends none in 60 s is killed.
    $SIG{ALRM} = sub { kill "KILL", $pid; waitpid($pid, 0); exit 1 };
    alarm 60;
    binmode $out; binmode $in;
    sub take { my ($n) = @_; my $b = ""; while (length($b) < $n) { my $r = read($out, $b, $n - length($b), length($b)); return undef unless $r; } $b }
    syswrite($in, pack("VV", 4, 0));
    my $found = 0;
    while (defined(my $h = take(8))) {
      my ($tag, $len) = unpack("VV", $h);
      my $body = $len ? take($len) : "";
      last unless defined $body;
      next unless $tag == 3;
      my ($strings_len, $tests_len) = unpack("VV", $body);
      my @names = unpack("V$tests_len", substr($body, 8, 4 * $tests_len));
      my $strings = substr($body, 8 + 8 * $tests_len, $strings_len);
      print substr($strings, $_, index($strings, "\0", $_) - $_), "\n" for @names;
      $found = 1;
      last;
    }
    syswrite($in, pack("VV", 0, 0)); close $in; waitpid($pid, 0);
    exit($found ? 0 : 1);
  ' "$1"
}
if ! list_tests "$bin" >"$outdir/tests.txt"; then
  echo "repro-rollout-routing: $bin did not list its tests; see $outdir/build.txt" >&2
  exit 2
fi
if ! grep -qF -- "$filter" "$outdir/tests.txt"; then
  echo "repro-rollout-routing: the filter \"$filter\" matched no test; the binary holds only:" >&2
  sed 's/^/  /' "$outdir/tests.txt" >&2
  exit 2
fi
echo "repro-rollout-routing: the build's own run exited $build_status; looping $bin"

pids=
stop_burners() {
  for pid in $pids; do kill "$pid" 2>/dev/null; done
  for pid in $pids; do wait "$pid" 2>/dev/null; done
  pids=
}
trap stop_burners EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
i=0
while [ "$i" -lt "$burners" ]; do
  # Busy for a random time up to 1 s, then idle up to 1 s: steady load slows the test and the
  # server alike, while bursts shift their timing against each other, which the race needs.
  perl -MTime::HiRes=time,sleep -e 'srand($$); while (1) { my $e = time + rand(1); 1 while time < $e; sleep rand(1) }' &
  pids="$pids $!"
  i=$((i + 1))
done

echo "repro-rollout-routing: $runs runs, $parallel at a time, $burners burners, limit ${limit}s, output in $outdir"
export bin outdir limit root
# Each run's number is the last argument xargs gives bash: BSD xargs -I limits the size of the
# command it substitutes into.
seq 1 "$runs" | xargs -n 1 -P "$parallel" bash -c '
  out=$outdir/run$1.txt
  if "$root/scripts/run-with-hang-dump.sh" "$limit" "$bin" >"$out" 2>&1; then
    rm -f "$out"; echo pass
  elif ! grep -q "waiting for the routing change of deployment" "$out"; then
    echo "fail run$1"
  elif grep -q "logPropagation: temporal-sys-worker-deployment:[^:]*: running," "$out" &&
    grep -q "logPropagation: temporal-sys-worker-deployment-version:" "$out" &&
    ! grep -Eq "logPropagation: [^ ]*: [a-z_]+, history length [0-9]+, [1-9][0-9]* pending" "$out" &&
    ! grep -Eq "logPropagation: [^ ]*: [A-Za-z]+$|logPropagation: describing" "$out"; then
    echo "lost-signal run$1"
  else
    echo "stall run$1"
  fi
' repro-run >"$outdir/results.txt"
stop_burners

for kind in pass lost-signal stall fail; do
  printf '%-12s %d\n' "$kind" "$(grep -Ec "^$kind( |$)" "$outdir/results.txt")"
done
grep -v '^pass$' "$outdir/results.txt" | sed "s#run\([0-9]*\)\$#$outdir/run\1.txt#"
[ "$(grep -c '^pass$' "$outdir/results.txt")" -eq "$runs" ]
