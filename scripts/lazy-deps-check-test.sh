#!/usr/bin/env bash
# Tests scripts/lazy-deps-check.sh's --pkg-dir mode on made-up package directories, named by the
# hashes build.zig.zon pins, so it changes nothing in this checkout and needs no network. It
# also runs the full mode with a stub for zig (including a case that checks a protobuf fetch adds
# nothing to Zig's global tmp/, and one with a read-only global cache, skipped as root) and,
# where the checkout's zig-pkg holds protobuf and the host's protoc, offline with the real Zig.
# Prints one line per failed case and exits 1 if any failed.
#
# Usage: scripts/lazy-deps-check-test.sh
#        ZIG=<zig> scripts/lazy-deps-check-test.sh
#          The real-Zig case runs <zig> (default: zig on PATH); `zig build test` sets it to the
#          Zig running the build.
set -u
src="$(cd "$(dirname "$0")/.." && pwd)"
check="$src/scripts/lazy-deps-check.sh"
name="lazy-deps-check-test"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
failures=0
cases=0

# hash <dependency>: the hash build.zig.zon pins for it.
hash() {
  awk -v dep="$1" '
    $1 == "." dep || $1 == ".@\"" dep "\"" { found = 1; next }
    found && $1 == ".hash" { h = $3; gsub(/[",]/, "", h); print h; exit }
  ' "$src/build.zig.zon"
}

protobuf="$(hash protobuf)"
zlinter="$(hash zlinter)"
opentelemetry="$(hash opentelemetry)"
protoc="$(hash protoc-linux-x86_64)"
core="$(hash core-v1.2.0-x86_64-linux-gnu)"
for h in "$protobuf" "$zlinter" "$opentelemetry" "$protoc" "$core"; do
  [ -n "$h" ] || { echo "$name: cannot read a dependency's hash from build.zig.zon"; exit 1; }
done

# pkg <hash...>: a new package directory holding a directory per hash; prints its path.
pkg() {
  dir="$tmp/pkg$cases"
  mkdir -p "$dir"
  for h in "$@"; do mkdir -p "$dir/$h"; done
  printf '%s\n' "$dir"
}

# expect <exit code> <case name> <text stderr must contain, or "" for empty stderr> <args...>
expect() {
  want_code="$1" case_name="$2" want="$3"
  shift 3
  cases=$((cases + 1))
  err="$tmp/err$cases"
  bash "$check" "$@" >"$tmp/out$cases" 2>"$err"
  code=$?
  if [ "$code" -ne "$want_code" ]; then
    echo "$name: $case_name: exit $code, want $want_code; stderr: $(cat "$err")"
    failures=$((failures + 1))
  elif [ -s "$tmp/out$cases" ]; then
    echo "$name: $case_name: printed on stdout: $(cat "$tmp/out$cases")"
    failures=$((failures + 1))
  elif [ -z "$want" ] && [ -s "$err" ]; then
    echo "$name: $case_name: want empty stderr, got: $(cat "$err")"
    failures=$((failures + 1))
  elif [ -n "$want" ] && ! grep -qF -- "$want" "$err"; then
    echo "$name: $case_name: stderr lacks \"$want\": $(cat "$err")"
    failures=$((failures + 1))
  fi
}

expect 0 "clean" "" --pkg-dir "$(pkg "$protobuf")"
expect 1 "zlinter present" "lazy-deps-check: the default configuration fetched zlinter ($zlinter), which no default step may need at configure time" \
  --pkg-dir "$(pkg "$protobuf" "$zlinter")"
expect 1 "opentelemetry present" "lazy-deps-check: the default configuration fetched opentelemetry ($opentelemetry), which no default step may need at configure time" \
  --pkg-dir "$(pkg "$protobuf" "$opentelemetry")"
expect 0 "protoc and a core bundle allowed" "" --pkg-dir "$(pkg "$protobuf" "$protoc" "$core")"
dir="$(pkg)"
expect 1 "protobuf missing" "lazy-deps-check: $dir has no protobuf package: the package directory override did not take effect" --pkg-dir "$dir"
expect 2 "--pkg-dir without a directory" "usage: scripts/lazy-deps-check.sh" --pkg-dir
expect 2 "an unknown option" "usage: scripts/lazy-deps-check.sh" --bogus
expect 2 "too many arguments" "usage: scripts/lazy-deps-check.sh" zig extra arguments

# The full mode with a stub for zig, steered by the environment, so these cases need neither
# network nor this checkout's zig-pkg or global cache: each names a package directory
# (ZIG_LOCAL_PKG_DIR) and a global cache (STUB_GLOBAL, which `env` prints) it made. The stub's
# `fetch <dir>` puts p/<basename>.tar.gz in ZIG_GLOBAL_CACHE_DIR, and first leaves an entry in its
# tmp/, as Zig 0.17.1's fetch leaves its unpacked copy there; it does not create tmp/ itself,
# so the check must give its global cache one. Its `build` fails like Zig
# ("NotDir") when a link in ZIG_GLOBAL_CACHE_DIR dangles or leads back into a scratch directory
# of the check, fails unless its arguments after `--cache-dir <dir>` are STUB_ARGS, and fails
# when protobuf is already in the package directory. Then, as Zig does, it unpacks protobuf into
# ZIG_LOCAL_PKG_DIR only when the global cache holds its tarball, unless STUB_IGNORE_PKG_DIR is
# set (an override Zig ignored), and creates STUB_EXTRA there too (a request the check forbids).
cat >"$tmp/stub-zig" <<'EOF'
#!/usr/bin/env bash
# device <dir>: the made-up filesystem <dir> is on, named by the nearest directory above it that
# holds a .stub-device file ("" for none). Zig compiles into the global cache's tmp/ and renames
# the result into its o/, which fails ("CrossDevice") when the two are on different filesystems.
device() {
  d="$(cd -P "$1" && pwd -P)" || return 1
  while [ -n "$d" ] && [ ! -e "$d/.stub-device" ]; do d="${d%/*}"; done
  printf '%s\n' "$d"
}
case "$1" in
  env) printf '%s\n' '.{' "    .global_cache_dir = \"$STUB_GLOBAL\"," '}' ;;
  fetch)
    [ $# -eq 2 ] || exit 1
    if [ -d "$ZIG_GLOBAL_CACHE_DIR/o" ] && [ "$(device "$ZIG_GLOBAL_CACHE_DIR/tmp")" != "$(device "$ZIG_GLOBAL_CACHE_DIR/o")" ]; then
      echo "stub-zig: failed to rename compilation results from tmp/ into o/: CrossDevice" >&2
      exit 1
    fi
    mkdir "$ZIG_GLOBAL_CACHE_DIR/tmp/stub-fetch.$$" || exit 1
    : >"$ZIG_GLOBAL_CACHE_DIR/p/${2##*/}.tar.gz" || exit 1
    printf '%s\n' "${2##*/}"
    ;;
  build)
    for entry in "$ZIG_GLOBAL_CACHE_DIR"/*; do
      if [ ! -d "$entry" ]; then echo "stub-zig: $entry: NotDir" >&2; exit 1; fi
      case "${entry##*/}" in lazy-deps-check.*) echo "stub-zig: $entry links a scratch directory" >&2; exit 1 ;; esac
    done
    [ "$2 $3" = "-l --cache-dir" ] || { echo "stub-zig: unexpected arguments: $*" >&2; exit 1; }
    shift 4
    [ "$*" = "${STUB_ARGS:-}" ] || { echo "stub-zig: options \"$*\", want \"${STUB_ARGS:-}\"" >&2; exit 1; }
    [ -z "${STUB_IGNORE_PKG_DIR:-}" ] || exit 0
    if [ -e "$ZIG_LOCAL_PKG_DIR/$STUB_PROTOBUF" ]; then
      echo "stub-zig: protobuf is in the package directory before the configure" >&2
      exit 1
    fi
    if [ -e "$ZIG_GLOBAL_CACHE_DIR/p/$STUB_PROTOBUF.tar.gz" ]; then mkdir -p "$ZIG_LOCAL_PKG_DIR/$STUB_PROTOBUF"; fi
    if [ -n "${STUB_EXTRA:-}" ]; then mkdir -p "$ZIG_LOCAL_PKG_DIR/$STUB_EXTRA"; fi
    ;;
  *) exit 1 ;;
esac
EOF
chmod +x "$tmp/stub-zig"
export STUB_PROTOBUF="$protobuf"
mkdir -p "$tmp/global-with-protobuf/p" "$tmp/global-empty/p"
mkdir -p "$tmp/global-with-tmp/p" "$tmp/global-with-tmp/tmp/earlier"
: >"$tmp/global-with-protobuf/p/$protobuf.tar.gz"

# A global cache under the checkout, as CI sets ZIG_GLOBAL_CACHE_DIR to its .zig-cache: `zig
# env` then names it relatively, and links to its entries must still resolve from the scratch
# global cache.
rel_global=".zig-cache/$name.$$"
trap 'chmod u+w "$tmp/global-read-only" "$tmp/global-read-only/tmp" 2>/dev/null; rm -rf "$tmp" "${src:?}/$rel_global"' EXIT
mkdir -p "$src/$rel_global/h" "$src/$rel_global/o" "$src/$rel_global/p" "$src/$rel_global/lazy-deps-check.1"
: >"$src/$rel_global/p/$protobuf.tar.gz"
STUB_GLOBAL="$rel_global" ZIG_LOCAL_PKG_DIR="$(pkg)" \
  expect 0 "a global cache zig env names relatively" "" "$tmp/stub-zig"

# A configure that ignores the package directory override: the checkout's protobuf must not
# stand in for the one the configure should have unpacked.
dir="$(pkg "$protobuf")"
STUB_GLOBAL="$tmp/global-with-protobuf" ZIG_LOCAL_PKG_DIR="$dir" STUB_IGNORE_PKG_DIR=1 \
  expect 1 "the package directory override ignored" "has no protobuf package: the package directory override did not take effect" "$tmp/stub-zig"

# Protobuf only in the checkout's package directory: the check fetches it into its own global
# cache (the stub fails if it was linked instead) and the configure unpacks it from there.
STUB_GLOBAL="$tmp/global-empty" ZIG_LOCAL_PKG_DIR="$(pkg "$protobuf")" \
  expect 0 "protobuf only in the package directory" "" "$tmp/stub-zig"

# The same with a global cache that has a tmp/: what the fetch leaves in the check's own tmp/ must
# not reach Zig's, which nothing would ever clean.
STUB_GLOBAL="$tmp/global-with-tmp" ZIG_LOCAL_PKG_DIR="$(pkg "$protobuf")" \
  expect 0 "protobuf fetched with a global tmp present" "" "$tmp/stub-zig"
cases=$((cases + 1))
left="$(ls -A "$tmp/global-with-tmp/tmp")"
if [ "$left" != earlier ]; then
  echo "$name: Zig's global tmp after a protobuf fetch: want only \"earlier\", got: $(printf '%s\n' "$left" | tr '\n' ' ')"
  failures=$((failures + 1))
fi

# A read-only global cache (a shared or mounted one): the scratch global cache lives in its tmp/,
# so the check cannot run, and must say so in one line naming the directory rather than end on
# mkdir's own error. Skipped as root, where the mode bits deny no write; not counted then.
ro_global="$tmp/global-read-only"
mkdir -p "$ro_global/p" "$ro_global/tmp"
if [ "$(id -u)" -ne 0 ]; then
  chmod a-w "$ro_global/tmp" "$ro_global"
  before=$failures
  STUB_GLOBAL="$ro_global" ZIG_LOCAL_PKG_DIR="$(pkg "$protobuf")" \
    expect 1 "a read-only global cache" "lazy-deps-check: cannot create a scratch global cache in $ro_global/tmp: Zig's global cache $ro_global must be writable" "$tmp/stub-zig"
  if [ "$failures" -eq "$before" ] && [ "$(wc -l <"$tmp/err$cases")" -ne 1 ]; then
    echo "$name: a read-only global cache: want one line on stderr, got: $(cat "$tmp/err$cases")"
    failures=$((failures + 1))
  fi
  chmod u+w "$ro_global" "$ro_global/tmp"
fi

# Zig's global cache on a filesystem other than the checkout's (another volume, a tmpfs /tmp):
# what Zig compiles into the scratch cache's tmp/ it renames into the o/ the scratch cache links,
# so that tmp/ must be on the o/'s filesystem, as Zig's own tmp/ is.
mkdir -p "$tmp/other-device/global/p" "$tmp/other-device/global/tmp" "$tmp/other-device/global/o"
: >"$tmp/other-device/.stub-device"
STUB_GLOBAL="$tmp/other-device/global" ZIG_LOCAL_PKG_DIR="$(pkg "$protobuf")" \
  expect 0 "protobuf fetched with Zig's global cache on another filesystem" "" "$tmp/stub-zig"

dir="$(pkg)"
mkdir -p "$dir/real-protobuf"
ln -s "$dir/real-protobuf" "$dir/$protobuf"
expect 1 "protobuf a link" "lazy-deps-check: $dir has no protobuf package: the package directory override did not take effect" --pkg-dir "$dir"

# -D options are passed to the configure in order and named in the messages.
STUB_GLOBAL="$tmp/global-with-protobuf" ZIG_LOCAL_PKG_DIR="$(pkg)" STUB_ARGS="-Dprotoc=/x -Dcore-lib=/y" \
  expect 0 "options forwarded" "" "$tmp/stub-zig" -Dprotoc=/x -Dcore-lib=/y
STUB_GLOBAL="$tmp/global-with-protobuf" ZIG_LOCAL_PKG_DIR="$(pkg)" STUB_ARGS="-Dprotoc=/x -Dcore-lib=/y" STUB_EXTRA="$zlinter" \
  expect 1 "options named in a finding" "lazy-deps-check: the configuration with -Dprotoc=/x -Dcore-lib=/y fetched zlinter (" \
  "$tmp/stub-zig" -Dprotoc=/x -Dcore-lib=/y
expect 2 "an argument after zig that is not an option" "usage: scripts/lazy-deps-check.sh" "$tmp/stub-zig" notanoption

# The full mode, offline, with Zig's global cache emptied of packages while the checkout's
# zig-pkg still holds protobuf and the host's protoc (a cleared ~/.cache/zig, or a self-hosted
# runner whose .zig-cache was emptied but whose zig-pkg was kept). `zig build core` needs no
# network then, so the check `zig build test` runs must not need it either. Needs zig on PATH
# (or $ZIG); skipped where zig-pkg lacks those packages.
offline_zig="${ZIG:-zig}"
case "$(uname -s)-$(uname -m)" in
  Darwin-arm64) host_protoc="$(hash protoc-osx-aarch_64)" ;;
  Darwin-x86_64) host_protoc="$(hash protoc-osx-x86_64)" ;;
  Linux-x86_64) host_protoc="$(hash protoc-linux-x86_64)" ;;
  Linux-aarch64) host_protoc="$(hash protoc-linux-aarch_64)" ;;
  *) host_protoc="" ;;
esac
real_global="$("$offline_zig" env 2>/dev/null | sed -n 's/^ *\.global_cache_dir = "\(.*\)",$/\1/p')"
# Absolute, so the links below resolve: `zig env` names a global cache under the working
# directory relatively.
[ -d "$real_global" ] && real_global="$(cd "$real_global" && pwd)"
if [ -n "$host_protoc" ] && [ -d "$src/zig-pkg/$protobuf" ] && [ -d "$src/zig-pkg/$host_protoc" ] && [ -d "$real_global" ]; then
  mkdir -p "$tmp/global-without-packages/p"
  for entry in "$real_global"/*; do
    [ -e "$entry" ] || continue
    [ "${entry##*/}" = p ] || ln -s "$entry" "$tmp/global-without-packages/${entry##*/}"
  done
  cases=$((cases + 1))
  if ! ZIG_GLOBAL_CACHE_DIR="$tmp/global-without-packages" NO_PROXY="" no_proxy="" \
    https_proxy=http://127.0.0.1:9 http_proxy=http://127.0.0.1:9 all_proxy=http://127.0.0.1:9 \
    HTTPS_PROXY=http://127.0.0.1:9 HTTP_PROXY=http://127.0.0.1:9 ALL_PROXY=http://127.0.0.1:9 \
    bash "$check" "$offline_zig" >"$tmp/out$cases" 2>"$tmp/err$cases"; then
    echo "$name: offline, packages only in zig-pkg: the check fetched what zig-pkg already holds; stderr: $(tail -3 "$tmp/err$cases")"
    failures=$((failures + 1))
  fi
fi

if [ "$failures" -ne 0 ]; then
  echo "$name: $failures of $cases cases failed"
  exit 1
fi
