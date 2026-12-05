#!/usr/bin/env bash
# Checks that the default configuration of this checkout (`zig build` with no -D option) fetches
# no lazy dependency that only some steps need. Zig 0.17.1 configures one graph for all steps,
# so a lazy dependency requested at configure time is fetched by every command, `zig build core`
# included; build.zig gates zlinter, opentelemetry, temporal_features and samples_go behind
# internal options set by nested builds instead (AGENTS.md). The host's protoc-* package (cargo
# needs it to build the core) and the target's core-* bundle (linked when the submodule is
# missing) are allowed.
#
# It configures into a fresh package directory and a fresh cache, then compares the package
# directory with build.zig.zon: for every dependency with `.lazy = true` whose name does not
# start with protoc- or core-, a directory named by its hash must not exist. The protobuf
# dependency is the control: it is never linked into the fresh package directory, so the
# configure itself must unpack it there, and its directory must exist and be a real directory,
# not a link. That shows the package directory override took effect.
#
# Zig unpacks every package it finds in the global cache's p/ into the package directory,
# requested or not, so the configure gets a global cache of its own: links to every entry of
# Zig's except p/ and tmp/. Its p/ links Zig's packages except those of a lazy dependency the
# check forbids; a request for one then fetches it from its URL into the package directory,
# which the check reports (or, offline, the configure fails). Its tmp/ is a fresh directory of
# its own, because Zig 0.17.1's `zig fetch <dir>` leaves its unpacked copy in the global cache's
# tmp/. The fresh global cache is itself a directory in Zig's tmp/ (tmp/lazy-deps-check.<pid>/),
# removed on every exit: Zig renames what it compiles in tmp/ into o/, linked or created on
# demand, which fails (CrossDevice) unless both are on the filesystem of Zig's global cache. So
# Zig's global cache must be writable (a read-only shared one fails the check with a message
# saying so). A run killed without its trap (SIGKILL) leaves its tmp/lazy-deps-check.<pid>/
# behind, as Zig's own killed fetches and compiles leave .tmp-* entries there; the next run with
# the same pid removes it.
# The packages of the checkout's own package directory (ZIG_LOCAL_PKG_DIR, default zig-pkg/)
# are linked into the fresh one under the same rule, except protobuf: when Zig's global cache
# has no protobuf tarball, `<zig> fetch` packs the checkout's copy into the fresh global cache's
# p/, from which the configure unpacks it. So no network is needed once either that directory or
# Zig's global cache holds protobuf and the host's protoc, as for `zig build core`. The script
# leaves nothing outside .zig-cache/lazy-deps-check.<pid>/ except through the linked compile
# caches (build runner artifacts in o/, h/, z/, b/), and nothing in Zig's global tmp/ or p/
# beyond that fresh global cache while it runs.
#
# Usage: scripts/lazy-deps-check.sh [<zig> [-D<option>...]]
#          Configures with <zig> (default: zig) in .zig-cache/lazy-deps-check.<pid>/, removed on
#          every exit, and checks the package directory it filled. The -D options (`zig build
#          test` passes its -Dcore-lib, -Dcore-bundle and -Dprotoc) are passed to the configure
#          in order; with none, the check covers the default configuration. Zig's global cache
#          is the one `<zig> env` names (ZIG_GLOBAL_CACHE_DIR, when set); a relative one is read
#          from the checkout root, where the script runs Zig.
#        scripts/lazy-deps-check.sh --pkg-dir <dir>
#          Only checks <dir> (for scripts/lazy-deps-check-test.sh).
# Exits 0 when clean, 1 on a problem or a failed configure or fetch, 2 on bad arguments. Prints
# nothing on success, and one line on stderr per problem.
set -uo pipefail
name="lazy-deps-check"
root="$(cd "$(dirname "$0")/.." && pwd)"

usage() {
  echo "usage: scripts/lazy-deps-check.sh [<zig> [-D<option>...]] | --pkg-dir <dir>" >&2
  exit 2
}

pkg_dir=""
zig=zig
opts=()
if [ $# -ge 1 ] && [ "$1" = --pkg-dir ]; then
  [ $# -eq 2 ] && [ -n "$2" ] || usage
  pkg_dir="$2"
elif [ $# -ge 1 ]; then
  case "$1" in -*) usage ;; esac
  zig="$1"
  shift
  for opt in "$@"; do
    case "$opt" in -D*) ;; *) usage ;; esac
  done
  opts=("$@")
fi
if [ ${#opts[@]} -eq 0 ]; then
  config="the default configuration"
else
  config="the configuration with ${opts[*]}"
fi

cd "$root" || exit 1

# build.zig.zon's dependencies as "<name> <hash> <lazy>" lines.
deps="$(awk '
  /^    \.dependencies = \.\{/ { in_deps = 1; next }
  in_deps && /^    \},/ { in_deps = 0 }
  !in_deps { next }
  /^        \.[@A-Za-z_"0-9-]+ = \.\{/ {
    dep = $1; sub(/^\./, "", dep); gsub(/^@"|"$/, "", dep); hash = ""; lazy = "false"; next
  }
  /^            \.hash = "/ { hash = $3; gsub(/[",]/, "", hash); next }
  /^            \.lazy = true/ { lazy = "true"; next }
  /^        \},/ { if (dep != "") print dep, hash, lazy; dep = "" }
' build.zig.zon)"
if [ -z "$deps" ]; then
  echo "$name: found no dependencies in build.zig.zon" >&2
  exit 1
fi

# forbidden <dep> <lazy>: whether the default configuration must not request the dependency.
forbidden() {
  [ "$2" = true ] || return 1
  case "$1" in protoc-* | core-*) return 1 ;; esac
  return 0
}

if [ -z "$pkg_dir" ]; then
  # Relative to the build root: an absolute ZIG_LOCAL_PKG_DIR makes protobuf's own path
  # dependency fail with "expected path relative to build root". A fresh --cache-dir, so a
  # cached configuration cannot hide a request. Not `zig build --system`, which panics with this
  # build on Zig 0.17.1.
  scratch=".zig-cache/$name.$$"
  sglobal=""
  trap 'rm -rf "$scratch" ${sglobal:+"$sglobal"}' EXIT
  trap 'exit 1' HUP INT TERM
  rm -rf "$scratch"
  mkdir -p "$scratch" || exit 1
  global="$("$zig" env | sed -n 's/^ *\.global_cache_dir = "\(.*\)",$/\1/p')"
  if [ -z "$global" ] || [ ! -d "$global" ]; then
    echo "$name: cannot find Zig's global cache directory with $zig env" >&2
    exit 1
  fi
  # `zig env` names a global cache under the working directory relatively (CI sets
  # ZIG_GLOBAL_CACHE_DIR to the checkout's .zig-cache), and a relative link target is read from
  # the link's own directory, so every link would dangle. Link absolute paths.
  global="$(cd "$global" && pwd)" || exit 1
  # Named by the pid, as the scratch directory is: one left by a killed run of an earlier process
  # with this pid is removed first.
  sglobal="$global/tmp/$name.$$"
  rm -rf "$sglobal"
  if ! mkdir -p "$sglobal/p" "$sglobal/tmp" 2>/dev/null; then
    echo "$name: cannot create a scratch global cache in $global/tmp: Zig's global cache $global must be writable" >&2
    exit 1
  fi
  for entry in "$global"/*; do
    [ -e "$entry" ] || continue
    base="${entry##*/}"
    case "$base" in
      # p/ is filtered below; tmp/ is the fresh cache's own, so that what a fetch unpacks there
      # is removed on exit.
      p | tmp) continue ;;
      # This run's scratch directory and other runs', when the global cache is .zig-cache.
      "$name".*) continue ;;
    esac
    ln -s "$entry" "$sglobal/$base" || exit 1
  done
  hidden=" "
  protobuf=""
  while read -r dep hash lazy; do
    if forbidden "$dep" "$lazy"; then hidden="$hidden$hash "; fi
    if [ "$dep" = protobuf ]; then protobuf="$hash"; fi
  done <<EOF
$deps
EOF
  for entry in "$global"/p/*; do
    [ -e "$entry" ] || continue
    base="${entry##*/}"
    case "$hidden" in *" ${base%.tar.gz} "*) continue ;; esac
    ln -s "$entry" "$sglobal/p/$base" || exit 1
  done
  # The checkout's own package directory too: a build reads its packages from there and never
  # copies them into the global cache, so a checkout whose global cache was cleared (or a
  # runner that keeps zig-pkg but not ~/.cache/zig) builds offline, and the check must too.
  # Linked, not copied (core bundles are large); the forbidden ones are left out, as above, and
  # so is protobuf, which the configure must unpack itself.
  mkdir -p "$scratch/pkg" || exit 1
  local_pkg="${ZIG_LOCAL_PKG_DIR:-zig-pkg}"
  case "$local_pkg" in /*) ;; *) local_pkg="$root/$local_pkg" ;; esac
  for entry in "$local_pkg"/*; do
    [ -e "$entry" ] || continue
    base="${entry##*/}"
    case "$hidden" in *" $base "*) continue ;; esac
    [ "$base" = "$protobuf" ] && continue
    ln -s "$entry" "$scratch/pkg/$base" || exit 1
  done
  # Offers the checkout's protobuf through the fresh global cache, with no network. Without
  # --save, so the fetch changes neither zig-pkg nor build.zig.zon. A copy whose hash does not
  # match leaves no tarball, and the configure then fetches protobuf from its URL.
  if [ -n "$protobuf" ] && [ ! -e "$sglobal/p/$protobuf.tar.gz" ] && [ -d "$local_pkg/$protobuf" ]; then
    if ! ZIG_GLOBAL_CACHE_DIR="$sglobal" \
      "$zig" fetch "$local_pkg/$protobuf" >"$scratch/fetch.log" 2>&1; then
      cat "$scratch/fetch.log" >&2
      echo "$name: $zig fetch $local_pkg/$protobuf failed" >&2
      exit 1
    fi
  fi
  if ! ZIG_GLOBAL_CACHE_DIR="$sglobal" ZIG_LOCAL_PKG_DIR="$scratch/pkg" \
    "$zig" build -l --cache-dir "$scratch/cache" ${opts[@]+"${opts[@]}"} >"$scratch/configure.log" 2>&1; then
    cat "$scratch/configure.log" >&2
    echo "$name: zig build -l failed in $config" >&2
    exit 1
  fi
  pkg_dir="$scratch/pkg"
fi

status=0
have_protobuf=0
while read -r dep hash lazy; do
  if [ "$dep" = protobuf ]; then
    # A real directory: a link would be the checkout's copy, not one the configure unpacked.
    [ -d "$pkg_dir/$hash" ] && [ ! -L "$pkg_dir/$hash" ] && have_protobuf=1
    continue
  fi
  forbidden "$dep" "$lazy" || continue
  if [ -e "$pkg_dir/$hash" ]; then
    echo "$name: $config fetched $dep ($hash), which no default step may need at configure time" >&2
    status=1
  fi
done <<EOF
$deps
EOF
if [ "$have_protobuf" -eq 0 ]; then
  echo "$name: $pkg_dir has no protobuf package: the package directory override did not take effect" >&2
  status=1
fi
exit "$status"
