#!/usr/bin/env bash
# Tests scripts/run-with-hang-dump.sh: a command that exits within its limit, one that times out
# while an unrelated process runs from a .zig-cache/o/ path, and SIGHUP and SIGQUIT sent to the
# script. The timeout must dump and kill the command's tree, including a grandchild in a process
# group of its own, and a signal must kill the tree and exit 128 plus the signal's number; both
# leave the unrelated process alone. Stubs for sample, gdb and sudo log the PIDs they are given
# instead of attaching a debugger. Everything runs under a fresh temporary directory, so two runs
# at once don't meet. zig build test runs it.
#
# Usage: bash scripts/run-with-hang-dump-test.sh
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
name=run-with-hang-dump-test

skip() { echo "$name: skipped: $1"; exit 0; }
command -v ps >/dev/null || skip "ps is not installed"
probe_pgid=$(bash -c 'set -m; sleep 5 </dev/null & p=$!; set +m; g=$(ps -o pgid= -p "$p" 2>/dev/null | tr -d " "); kill "$p"; [ "$g" = "$p" ] && echo ok' 2>/dev/null || true)
[ "$probe_pgid" = ok ] || skip "ps or job control (set -m) does not work here"

work="$(mktemp -d)"
unrelated=""
started="" # the group (as -<pgid>) and PIDs the running signal case started
cleanup() {
  if [ -n "$unrelated" ]; then kill -KILL "$unrelated" 2>/dev/null || true; fi
  local pid
  for pid in $started; do kill -KILL -- "$pid" 2>/dev/null || true; done
  rm -rf "$work"
}
trap cleanup EXIT
cases=0
failures=0

fail() { # <case> <what failed>
  echo "$name: $1: $2"
  failures=$((failures + 1))
}

# Stubs first on PATH: each logs the PID it would attach to.
mkdir -p "$work/bin"
cat >"$work/bin/sample" <<EOF
#!/bin/sh
echo "sample \$1" >>"$work/dump.log"
EOF
cat >"$work/bin/gdb" <<EOF
#!/bin/sh
while [ \$# -gt 0 ]; do
  if [ "\$1" = -p ]; then echo "gdb \$2" >>"$work/dump.log"; fi
  shift
done
EOF
cat >"$work/bin/sudo" <<'EOF'
#!/bin/sh
[ "$1" = -n ] && shift
exec "$@"
EOF
chmod +x "$work/bin/sample" "$work/bin/gdb" "$work/bin/sudo"
export PATH="$work/bin:$PATH"
: >"$work/dump.log"

# Sleeps whose args contain a .zig-cache/o/ path, as the script's dump looks for.
sleep_bin=$(command -v sleep)
mkdir -p "$work/.zig-cache/o/wrapped" "$work/.zig-cache/o/unrelated"
ln -s "$sleep_bin" "$work/.zig-cache/o/wrapped/sleep"
ln -s "$sleep_bin" "$work/.zig-cache/o/unrelated/sleep"

# (a) A command that exits within its limit: its status, and no dump.
cases=$((cases + 1))
status=0
"$root/scripts/run-with-hang-dump.sh" 30 sh -c 'exit 3' >"$work/a.out" 2>&1 || status=$?
[ "$status" -eq 3 ] || fail exit-status "expected exit 3, got $status: $(cat "$work/a.out")"
[ -s "$work/dump.log" ] && fail exit-status "dumped a command that exited: $(cat "$work/dump.log")"

# (b) A timeout, with an unrelated process running from a .zig-cache/o/ path.
cases=$((cases + 1))
"$work/.zig-cache/o/unrelated/sleep" 300 </dev/null &
unrelated=$!
disown "$unrelated"
status=0
# shellcheck disable=SC2016 # expanded by the wrapped shells
"$root/scripts/run-with-hang-dump.sh" 3 sh -c '
  "$1" 300 & echo $! >"$2"
  bash -c "set -m; \"\$0\" 300 </dev/null & echo \$! >\"\$1\"; wait" "$1" "$3" &
  wait' sh "$work/.zig-cache/o/wrapped/sleep" "$work/child.pid" "$work/grandchild.pid" \
  >"$work/b.out" 2>&1 || status=$?
[ "$status" -eq 124 ] || fail timeout "expected exit 124, got $status: $(cat "$work/b.out")"
child=$(cat "$work/child.pid" 2>/dev/null || true)
grandchild=$(cat "$work/grandchild.pid" 2>/dev/null || true)
if [ -z "$child" ] || [ -z "$grandchild" ]; then
  fail timeout "the wrapped command did not record its PIDs: $(cat "$work/b.out")"
else
  grep -qE "^(sample|gdb) $child\$" "$work/dump.log" ||
    fail timeout "the wrapped sleep $child was not dumped: $(cat "$work/dump.log")"
  grep -qE "^(sample|gdb) $grandchild\$" "$work/dump.log" ||
    fail timeout "the grandchild sleep $grandchild in its own group was not dumped: $(cat "$work/dump.log")"
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    kill -0 "$child" 2>/dev/null || kill -0 "$grandchild" 2>/dev/null || break
    sleep 0.5
  done
  kill -0 "$child" 2>/dev/null && fail timeout "the wrapped sleep $child is still running"
  kill -0 "$grandchild" 2>/dev/null && fail timeout "the grandchild sleep $grandchild is still running"
fi
grep -qE "^(sample|gdb) $unrelated\$" "$work/dump.log" &&
  fail timeout "the unrelated sleep $unrelated was dumped"
kill -0 "$unrelated" 2>/dev/null || fail timeout "the unrelated sleep $unrelated was killed"

# Runs the script on a wrapped sleep in a process group of its own, as a shell runs a job, and
# sends it <signal>: to its whole group (as a terminal does to its foreground job, or a shell to
# its jobs on a hangup) or to its PID alone. The command runs in a group of its own, so it never
# gets that signal itself: the script must kill the command's tree and exit <status> rather than
# die and leave it running with no time limit. Waits are bounded, so a script that ignores the
# signal fails the case instead of blocking it for the script's limit.
signal_case() { # <case> <signal> <group|pid> <status>
  local case=$1 signal=$2 target=$3 expected=$4 pid_file="$work/$1.pid" script_pid child status
  set -m
  # A shell without job control starts its background jobs with SIGQUIT ignored, which a script
  # cannot trap; with job control on it doesn't. ulimit -c 0 keeps the script's `sleep 1`, which
  # a signal to the group also hits, from leaving a core file.
  # shellcheck disable=SC2016 # expanded by the wrapped shell
  (
    ulimit -c 0
    cd "$work" && exec "$root/scripts/run-with-hang-dump.sh" 60 \
      sh -c '"$1" 300 & echo $! >"$2"; wait' sh "$work/.zig-cache/o/wrapped/sleep" "$pid_file"
  ) >"$work/$case.out" 2>&1 &
  script_pid=$!
  set +m
  started="$started -$script_pid $script_pid"
  for _ in $(seq 1 100); do [ -s "$pid_file" ] && break; sleep 0.1; done
  child=$(cat "$pid_file" 2>/dev/null || true)
  [ -n "$child" ] && started="$started $child"
  if [ "$target" = group ]; then
    kill -"$signal" -- -"$script_pid" 2>/dev/null || true
  else
    kill -"$signal" "$script_pid" 2>/dev/null || true
  fi
  for _ in $(seq 1 100); do kill -0 "$script_pid" 2>/dev/null || break; sleep 0.1; done
  if kill -0 "$script_pid" 2>/dev/null; then
    fail "$case" "the script still runs 10s after SIG$signal to its $target: $(cat "$work/$case.out")"
    kill -KILL -- -"$script_pid" 2>/dev/null || true
  fi
  status=0
  wait "$script_pid" 2>/dev/null || status=$?
  [ "$status" -eq "$expected" ] ||
    fail "$case" "expected exit $expected after SIG$signal to the script's $target, got $status: $(cat "$work/$case.out")"
  if [ -z "$child" ]; then
    fail "$case" "the wrapped command did not record its PID: $(cat "$work/$case.out")"
  else
    for _ in 1 2 3 4 5 6 7 8 9 10; do
      kill -0 "$child" 2>/dev/null || break
      sleep 0.5
    done
    if kill -0 "$child" 2>/dev/null; then
      fail "$case" "the wrapped sleep $child still runs after SIG$signal to the script's $target"
      kill -KILL "$child" 2>/dev/null || true
    fi
  fi
  kill -0 "$unrelated" 2>/dev/null || fail "$case" "the unrelated sleep $unrelated was killed"
  started="" # all gone by now, so cleanup must not signal their PIDs if the system reuses them
}

# (c) A hangup sent to the script's process group, as a shell does to its jobs when its terminal
# closes.
cases=$((cases + 1))
signal_case hangup HUP group 129

# (d) Ctrl-\ on a terminal: SIGQUIT to the foreground process group, the script's.
cases=$((cases + 1))
signal_case quit-group QUIT group 131

# (e) SIGQUIT sent to the script's PID alone.
cases=$((cases + 1))
signal_case quit-pid QUIT pid 131

if [ "$failures" -ne 0 ]; then
  echo "$name: $failures checks failed in $cases cases"
  exit 1
fi
