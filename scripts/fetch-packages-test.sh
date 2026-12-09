#!/usr/bin/env bash
# Tests scripts/fetch-packages.sh with stubs for zig and go, so it needs neither Zig, Go nor
# network, does not depend on whether the host has Go, and writes nothing in this checkout.
# Prints one line per failed case and exits 1 if any failed.
#
# Usage: scripts/fetch-packages-test.sh
set -u
src="$(cd "$(dirname "$0")/.." && pwd)"
script="$src/scripts/fetch-packages.sh"
name="fetch-packages-test"
tmp="$(mktemp -d)"
bash="$(command -v bash)"
trap 'rm -rf "$tmp"' EXIT
failures=0
cases=0

# The stub appends its arguments, one call per line, to STUB_CALLS, writes "stub stderr <n>" on
# stderr and a step list on stdout, and fails on call number STUB_FAIL_AT.
cat >"$tmp/stub-zig" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"$STUB_CALLS"
n=$(wc -l <"$STUB_CALLS" | tr -d ' ')
echo "stub stderr $n" >&2
echo "  install (default)"
[ "$n" != "${STUB_FAIL_AT:-}" ] || exit 1
exit 0
EOF
chmod +x "$tmp/stub-zig"

# The script looks Go up on PATH, as build.zig does. Every case runs with a stub go first on
# PATH; the cases without Go run with a PATH that holds only links to the tools the script and
# the zig stub need, resolved here before PATH changes.
mkdir -p "$tmp/go-bin" "$tmp/no-go-bin"
printf '#!/bin/sh\nexit 0\n' >"$tmp/go-bin/go"
chmod +x "$tmp/go-bin/go"
for tool in bash env dirname wc tr; do
  found="$(command -v "$tool")" || {
    echo "$name: no $tool on PATH"
    exit 1
  }
  ln -s "$found" "$tmp/no-go-bin/$tool"
done
with_go="$tmp/go-bin:$PATH"
no_go="$tmp/no-go-bin"

# expect <exit code> <case name> <text stderr must contain, or ""> <calls wanted, one per line,
# or "" for none> <args...>
expect() {
  want_code="$1" case_name="$2" want_err="$3" want_calls="$4"
  shift 4
  cases=$((cases + 1))
  calls="$tmp/calls$cases"
  : >"$calls"
  PATH="${CASE_PATH:-$with_go}" STUB_CALLS="$calls" "$bash" "$script" "$@" >"$tmp/out$cases" 2>"$tmp/err$cases"
  code=$?
  got_calls="$(cat "$calls")"
  if [ "$code" -ne "$want_code" ]; then
    echo "$name: $case_name: exit $code, want $want_code; stderr: $(cat "$tmp/err$cases")"
    failures=$((failures + 1))
  elif [ -s "$tmp/out$cases" ]; then
    echo "$name: $case_name: printed on stdout: $(cat "$tmp/out$cases")"
    failures=$((failures + 1))
  elif [ -n "$want_err" ] && ! grep -qF -- "$want_err" "$tmp/err$cases"; then
    echo "$name: $case_name: stderr lacks \"$want_err\": $(cat "$tmp/err$cases")"
    failures=$((failures + 1))
  elif [ "$got_calls" != "$want_calls" ]; then
    echo "$name: $case_name: zig called as \"$got_calls\", want \"$want_calls\""
    failures=$((failures + 1))
  fi
}

all_calls="build -l
build -l -Dopentelemetry=true
build -l -Dsamples-go=true -Dopentelemetry=true"
without_go_calls="build -l
build -l -Dopentelemetry=true"
go_warning="fetch-packages: no go on PATH: left out the configuration with -Dsamples-go=true -Dopentelemetry=true, so zig build samples-cross will fetch samples-go itself"

expect 0 "every configuration, in order" "" "$all_calls" "$tmp/stub-zig"
# Zig's own stderr (its `info: fetching lazy dependency` lines) reaches the step's log.
expect 0 "zig's stderr passed through" "stub stderr 2" "$all_calls" "$tmp/stub-zig"
STUB_FAIL_AT=2 expect 1 "the second configure fails" \
  "fetch-packages: zig build -l failed in the configuration with -Dopentelemetry=true" "$without_go_calls" "$tmp/stub-zig"
STUB_FAIL_AT=3 expect 1 "the samples-go configure fails" \
  "fetch-packages: zig build -l failed in the configuration with -Dsamples-go=true -Dopentelemetry=true" "$all_calls" "$tmp/stub-zig"
STUB_FAIL_AT=1 expect 1 "the first configure fails" \
  "fetch-packages: zig build -l failed in the default configuration" "build -l" "$tmp/stub-zig"
expect 2 "an option" "usage: scripts/fetch-packages.sh [<zig>]" "" -x
expect 2 "two arguments" "usage: scripts/fetch-packages.sh [<zig>]" "" "$tmp/stub-zig" extra

# With Go on PATH the script warns about nothing.
expect 0 "no warning with go" "" "$all_calls" "$tmp/stub-zig"
if grep -qF "no go on PATH" "$tmp/err$cases"; then
  echo "$name: no warning with go: stderr holds the warning: $(cat "$tmp/err$cases")"
  failures=$((failures + 1))
fi

# Without Go the samples-go entry is left out with one warning, and the others still run.
CASE_PATH="$no_go" expect 0 "without go" "$go_warning" "$without_go_calls" "$tmp/stub-zig"
if [ "$(grep -cF "no go on PATH" "$tmp/err$cases")" -ne 1 ]; then
  echo "$name: without go: want the warning once on stderr: $(cat "$tmp/err$cases")"
  failures=$((failures + 1))
fi
CASE_PATH="$no_go" STUB_FAIL_AT=2 expect 1 "without go, the second configure fails" \
  "fetch-packages: zig build -l failed in the configuration with -Dopentelemetry=true" "$without_go_calls" "$tmp/stub-zig"

# Without an argument the script runs `zig` from PATH: here, the stub.
mkdir -p "$tmp/bin"
ln -s "$tmp/stub-zig" "$tmp/bin/zig"
CASE_PATH="$tmp/bin:$with_go" expect 0 "zig from PATH by default" "" "$all_calls"
CASE_PATH="$tmp/bin:$no_go" expect 0 "zig from PATH by default, without go" "$go_warning" "$without_go_calls"

if [ "$failures" -ne 0 ]; then
  echo "$name: $failures of $cases cases failed"
  exit 1
fi
