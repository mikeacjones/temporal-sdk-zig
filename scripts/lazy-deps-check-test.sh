#!/usr/bin/env bash
# Tests scripts/lazy-deps-check.sh's --pkg-dir mode on made-up package directories, named by the
# hashes build.zig.zon pins, so it changes nothing in this checkout and needs no network. Prints
# one line per failed case and exits 1 if any failed.
#
# Usage: scripts/lazy-deps-check-test.sh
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

# The full mode with a global cache under the checkout, as CI sets ZIG_GLOBAL_CACHE_DIR to its
# .zig-cache: `zig env` then names it relatively, and links to its entries must still resolve
# from the scratch global cache. A stub stands in for zig: `env` names the relative directory,
# `build` fails like Zig ("NotDir") when a link in ZIG_GLOBAL_CACHE_DIR dangles or leads back
# into a scratch directory of the check, and otherwise puts protobuf in the package directory.
rel_global=".zig-cache/$name.$$"
trap 'rm -rf "$tmp" "${src:?}/$rel_global"' EXIT
mkdir -p "$src/$rel_global/h" "$src/$rel_global/o" "$src/$rel_global/p" "$src/$rel_global/lazy-deps-check.1"
cat >"$tmp/stub-zig" <<EOF
#!/usr/bin/env bash
case "\$1" in
  env) printf '%s\n' '.{' '    .global_cache_dir = "$rel_global",' '}' ;;
  build)
    for entry in "\$ZIG_GLOBAL_CACHE_DIR"/*; do
      if [ ! -d "\$entry" ]; then echo "stub-zig: \$entry: NotDir" >&2; exit 1; fi
      case "\${entry##*/}" in lazy-deps-check.*) echo "stub-zig: \$entry links a scratch directory" >&2; exit 1 ;; esac
    done
    mkdir -p "\$ZIG_LOCAL_PKG_DIR/$protobuf"
    ;;
  *) exit 1 ;;
esac
EOF
chmod +x "$tmp/stub-zig"
expect 0 "a global cache zig env names relatively" "" "$tmp/stub-zig"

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
