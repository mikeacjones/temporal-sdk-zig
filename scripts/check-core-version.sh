#!/usr/bin/env bash
# Fails if the deps/sdk-core submodule is not checked out at the tag in CORE_VERSION.
# Usage: scripts/check-core-version.sh
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
want="$(tr -d '[:space:]' < "$root/CORE_VERSION")"

if [ ! -e "$root/deps/sdk-core/.git" ]; then
  echo "deps/sdk-core is missing. Run: git submodule update --init --depth 1" >&2
  exit 1
fi

want_sha="$(git -C "$root/deps/sdk-core" rev-parse --verify --quiet "$want^{commit}" || true)"
if [ -z "$want_sha" ]; then
  git -C "$root/deps/sdk-core" fetch --quiet --depth 1 origin tag "$want"
  want_sha="$(git -C "$root/deps/sdk-core" rev-parse "$want^{commit}")"
fi
have_sha="$(git -C "$root/deps/sdk-core" rev-parse HEAD)"

if [ "$want_sha" != "$have_sha" ]; then
  echo "deps/sdk-core is at $have_sha, but CORE_VERSION says $want ($want_sha)." >&2
  exit 1
fi
echo "deps/sdk-core matches CORE_VERSION ($want, ${have_sha:0:7})"

# deps/Cargo.toml mirrors sdk-core's [workspace.*] tables because member crates inherit
# them; deps/rust-toolchain.toml mirrors sdk-core's toolchain. Both must stay in sync.
tables() { sed -n '/^\[workspace.dependencies\]/,$p' "$1"; }
if ! diff <(tables "$root/deps/sdk-core/Cargo.toml") <(tables "$root/deps/Cargo.toml") >/dev/null; then
  echo "deps/Cargo.toml [workspace.*] tables differ from deps/sdk-core/Cargo.toml:" >&2
  diff <(tables "$root/deps/sdk-core/Cargo.toml") <(tables "$root/deps/Cargo.toml") >&2 || true
  exit 1
fi
channel() { sed -n 's/^channel *= *"\(.*\)"/\1/p' "$1"; }
if [ "$(channel "$root/deps/sdk-core/rust-toolchain.toml")" != "$(channel "$root/deps/rust-toolchain.toml")" ]; then
  echo "deps/rust-toolchain.toml channel differs from deps/sdk-core/rust-toolchain.toml" >&2
  exit 1
fi
echo "deps/Cargo.toml and deps/rust-toolchain.toml match sdk-core"

"$root/scripts/list-protos.sh" --check

# CloudOperationsClient.default_version must match the bundled Cloud Operations API proto version.
cloud_version_file="$root/deps/sdk-core/crates/protos/protos/api_cloud_upstream/VERSION"
if [ ! -f "$cloud_version_file" ]; then
  echo "deps/sdk-core/crates/protos/protos/api_cloud_upstream/VERSION is missing" >&2
  exit 1
fi
want_cloud_version="$(tr -d '[:space:]' < "$cloud_version_file")"
if [ -z "$want_cloud_version" ]; then
  echo "deps/sdk-core/crates/protos/protos/api_cloud_upstream/VERSION is empty" >&2
  exit 1
fi
cloud_version_matches="$(awk '
  /^pub const CloudOperationsClient = struct [{]$/ { in_client = 1; next }
  in_client && /^[}];$/ { in_client = 0; next }
  in_client && /^    pub const default_version: \[\]const u8 = "[^"]*";$/ {
    sub(/^[^"]*"/, "")
    sub(/";$/, "")
    print "v:" $0
  }
' "$root/src/client.zig")"
if [ -z "$cloud_version_matches" ] || [ "$(printf '%s\n' "$cloud_version_matches" | wc -l | tr -d ' ')" -ne 1 ]; then
  echo "src/client.zig has no single 'pub const default_version: []const u8 = \"<version>\";' line in CloudOperationsClient" >&2
  exit 1
fi
have_cloud_version="${cloud_version_matches#v:}"
if [ "$have_cloud_version" != "$want_cloud_version" ]; then
  echo "CloudOperationsClient.default_version in src/client.zig is '$have_cloud_version', but deps/sdk-core/crates/protos/protos/api_cloud_upstream/VERSION is '$want_cloud_version'. Update default_version (and its docs/examples/tests) to match." >&2
  exit 1
fi
echo "CloudOperationsClient.default_version matches api_cloud_upstream/VERSION ($want_cloud_version)"
