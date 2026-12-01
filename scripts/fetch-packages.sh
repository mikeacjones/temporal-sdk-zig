#!/usr/bin/env bash
# Fetches every package that CI's build commands (`zig build core`, `zig build test` and `zig
# build samples-test`) read into the package directory (ZIG_LOCAL_PKG_DIR, default zig-pkg/), so
# those commands then build with no network. CI's hosted jobs cache that directory on a key of
# the runner and the hash of build.zig.zon and this script, and run this script only when the
# cache misses.
#
# Zig 0.17.1 fetches a lazy dependency only while configuring a build that requests it, and
# `zig build --fetch` fetches only the non-lazy ones, so the script configures the build (`zig
# build -l`) once per entry of `configurations` below: the default configuration (protobuf and
# the host's protoc, or the target's core bundle without the submodule), and each internal
# option that a nested build of a step CI runs sets (`nestedBuild` in build.zig). A step CI runs
# that gains a nested build with a new option must add that option here, or every CI run
# fetches its package. Nothing is added to the default configuration: scripts/lazy-deps-check.sh
# checks that it requests no gated lazy dependency.
#
# The default local and global caches are used, so the build runner compiled here is reused by
# the build that follows. Each configure's step list is discarded; Zig's stderr, with its `info:
# fetching lazy dependency <hash>` lines, is passed through. No retry: a failed fetch fails the
# script, and CI then saves nothing.
#
# Usage: scripts/fetch-packages.sh [<zig>]
#          Configures with <zig> (default: zig) from the checkout root.
# Exits 0 when every configure succeeded, 1 at the first that failed (naming its configuration
# on stderr after Zig's output), 2 on bad arguments. Prints nothing on stdout.
set -uo pipefail
name="fetch-packages"
root="$(cd "$(dirname "$0")/.." && pwd)"

# One configuration per entry: the -D options, separated by spaces, or "" for the default.
configurations=(
  ""
  "-Dopentelemetry=true"
)

usage() {
  echo "usage: scripts/fetch-packages.sh [<zig>]" >&2
  exit 2
}

zig=zig
if [ $# -gt 1 ]; then usage; fi
if [ $# -eq 1 ]; then
  case "$1" in "" | -*) usage ;; esac
  zig="$1"
fi

cd "$root" || exit 1

for configuration in "${configurations[@]}"; do
  opts=()
  # Word splitting on purpose: an entry is a list of options without spaces in them.
  # shellcheck disable=SC2206
  [ -z "$configuration" ] || opts=($configuration)
  if ! "$zig" build -l ${opts[@]+"${opts[@]}"} >/dev/null; then
    if [ -z "$configuration" ]; then
      described="the default configuration"
    else
      described="the configuration with $configuration"
    fi
    echo "$name: zig build -l failed in $described" >&2
    exit 1
  fi
done
exit 0
