#!/bin/sh
# Builds, starts, stops or removes the project's self-hosted Linux arm64 runner, a Docker
# container on the maintainer's Apple-silicon Mac. See README.md in this directory.
#
#   runner.sh up        build the image and start the runner (registers it the first time)
#   runner.sh status    the container's state and the runner's state on GitHub
#   runner.sh logs      follow the runner's output
#   runner.sh down      stop and remove the container; the volume keeps the registration
#   runner.sh remove    down, then unregister the runner and delete its volume
#
# It needs Docker and a `gh` signed in with admin access to the repository. RUNNER_REPO
# (mikeacjones/temporal-sdk-zig unless set) is the repository; RUNNER_MEMORY (16g unless set,
# what GitHub's ubuntu-24.04-arm runners have) is the most memory a job may use: at 12g the
# kernel killed the ReleaseSafe unit-test compile.
set -eu

repo=${RUNNER_REPO:-mikeacjones/temporal-sdk-zig}
memory=${RUNNER_MEMORY:-16g}
name=temporal-sdk-zig-runner-linux-arm64
image=$name
volume=$name-home
here=$(cd "$(dirname "$0")" && pwd)

down() {
  docker rm --force "$name" >/dev/null 2>&1 || true
}

case "${1:-}" in
  up)
    docker build --quiet --tag "$image" "$here" >/dev/null
    down
    # Used only when the volume holds no registration yet; it expires within the hour.
    token=$(gh api -X POST "repos/$repo/actions/runners/registration-token" --jq .token)
    docker run --detach --init --name "$name" --restart unless-stopped --memory "$memory" \
      -v "$volume:/home/runner" \
      -e "RUNNER_URL=https://github.com/$repo" -e "RUNNER_TOKEN=$token" -e "RUNNER_NAME=$name" \
      "$image" >/dev/null
    echo "started $name"
    ;;
  status)
    docker ps --all --filter "name=^$name\$" --format '{{.Names}}: {{.Status}}'
    gh api "repos/$repo/actions/runners" --jq ".runners[] | select(.name == \"$name\") | \"github: \(.status), busy: \(.busy)\""
    ;;
  logs)
    docker logs --follow --tail 50 "$name"
    ;;
  down)
    down
    ;;
  remove)
    down
    id=$(gh api "repos/$repo/actions/runners" --jq ".runners[] | select(.name == \"$name\") | .id")
    if [ -n "$id" ]; then gh api -X DELETE "repos/$repo/actions/runners/$id"; fi
    docker volume rm "$volume" >/dev/null 2>&1 || true
    echo "removed $name"
    ;;
  *)
    sed -n '2,12p' "$0" | sed 's/^# \{0,1\}//' >&2
    exit 2
    ;;
esac
