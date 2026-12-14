#!/bin/sh
# Builds, installs, starts, stops or removes the project's ephemeral self-hosted Linux x86_64
# runner, supervised by launchd and run as a fresh `docker run --platform linux/amd64 --rm`
# container per job on the maintainer's Apple-silicon Mac (OrbStack with Rosetta). See
# README.md in the parent directory.
#
#   runner.sh up        build the image and install/start the launchd ephemeral runner loop
#   runner.sh status    the launchd loop's state, the container's state, and GitHub's state
#   runner.sh logs      follow the supervisor and active container output
#   runner.sh down      stop the launchd loop and any active container
#   runner.sh remove    down, unregister on GitHub, and remove the launchd agent and image
#
# Needs Docker (OrbStack with rosetta=true) and a `gh` signed in with admin access to the
# repository. RUNNER_REPO (mikeacjones/temporal-sdk-zig unless set) is the repository;
# RUNNER_MEMORY (16g unless set) and RUNNER_CPUS (8 unless set) bound each job's container;
# RUNNER_INSTANCE (optional suffix like `-2`) lets multiple runners share one image.
set -eu

repo=${RUNNER_REPO:-mikeacjones/temporal-sdk-zig}
memory=${RUNNER_MEMORY:-16g}
cpus=${RUNNER_CPUS:-6}
suffix=${RUNNER_INSTANCE:-}
image=temporal-sdk-zig-runner-linux-x64
name=${image}${suffix}
svc_name=actions.runner.mikeacjones-temporal-sdk-zig.linux-x64${suffix}
svc_dir=$HOME/actions-runner/temporal-sdk-zig-linux-x64${suffix}
plist=$HOME/Library/LaunchAgents/$svc_name.plist
log_dir=$HOME/Library/Logs/$svc_name
here=$(cd "$(dirname "$0")" && pwd)

down() {
  if [ -f "$plist" ]; then
    launchctl unload "$plist" >/dev/null 2>&1 || true
  fi
  docker stop -t 25 "$name" >/dev/null 2>&1 || true
  docker rm --force "$name" >/dev/null 2>&1 || true
}

case "${1:-}" in
  up)
    docker build --platform linux/amd64 --quiet --tag "$image" "$here" >/dev/null
    down
    mkdir -p "$svc_dir" "$log_dir" "$HOME/Library/LaunchAgents"

    cat > "$svc_dir/runsvc.sh" <<EOF
#!/bin/sh
set -u
export PATH="\$HOME/.orbstack/bin:\$HOME/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
repo='$repo'
name='$name'
image='$image'
memory='$memory'
cpus='$cpus'

stopping=0
stop_runner() {
  stopping=1
  docker stop -t 25 "\$name" >/dev/null 2>&1 || true
  docker rm -f "\$name" >/dev/null 2>&1 || true
}
trap stop_runner INT TERM

while [ "\$stopping" -eq 0 ]; do
  docker rm -f "\$name" >/dev/null 2>&1 || true
  if ! docker version >/dev/null 2>&1; then
    echo "\$(date -u +%Y-%m-%dT%H:%M:%SZ) waiting for Docker/OrbStack daemon..."
    sleep 10 &
    wait \$!
    continue
  fi
  token=\$(GH_SPINNER_DISABLED=1 gh api -X POST "repos/\$repo/actions/runners/registration-token" --jq .token 2>/dev/null | tail -n 1 | tr -d '[:space:]' || true)
  if [ -z "\$token" ] || [ "\$token" = "null" ]; then
    echo "\$(date -u +%Y-%m-%dT%H:%M:%SZ) failed to obtain runner registration token; retrying in 10s..."
    sleep 10 &
    wait \$!
    continue
  fi
  echo "\$(date -u +%Y-%m-%dT%H:%M:%SZ) starting ephemeral container \$name"
  docker run --platform linux/amd64 --rm --init --name "\$name" --memory "\$memory" --cpus "\$cpus" \\
    -e "RUNNER_URL=https://github.com/\$repo" \\
    -e "RUNNER_TOKEN=\$token" \\
    -e "RUNNER_NAME=\$name" \\
    "\$image" &
  wait \$!
  rc=\$?
  echo "\$(date -u +%Y-%m-%dT%H:%M:%SZ) container \$name exited with status \$rc"
  if [ "\$stopping" -eq 0 ] && [ "\$rc" -ne 0 ]; then
    sleep 5 &
    wait \$!
  fi
done
EOF
    chmod +x "$svc_dir/runsvc.sh"

    cat > "$plist" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
  <dict>
    <key>Label</key>
    <string>$svc_name</string>
    <key>ProgramArguments</key>
    <array>
      <string>$svc_dir/runsvc.sh</string>
    </array>
    <key>WorkingDirectory</key>
    <string>$svc_dir</string>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>LimitLoadToSessionType</key>
    <string>Aqua</string>
    <key>StandardOutPath</key>
    <string>$log_dir/stdout.log</string>
    <key>StandardErrorPath</key>
    <string>$log_dir/stderr.log</string>
    <key>ProcessType</key>
    <string>Background</string>
  </dict>
</plist>
EOF
    launchctl load -w "$plist"
    echo "started ephemeral $name ($svc_name)"
    ;;
  status)
    if launchctl list | grep -q "$svc_name"; then
      launchctl list | grep "$svc_name" | awk '{print "launchd: running (pid " $1 ", last exit " $2 ")"}'
    else
      echo "launchd: stopped"
    fi
    docker ps --all --filter "name=^$name\$" --format 'container: {{.Names}} ({{.Status}})'
    gh api "repos/$repo/actions/runners" --jq ".runners[] | select(.name == \"$name\") | \"github: \(.status), busy: \(.busy)\""
    ;;
  logs)
    tail -n 20 "$log_dir/stdout.log" "$log_dir/stderr.log" 2>/dev/null || true
    if docker ps --filter "name=^$name\$" --format '{{.Names}}' | grep -q "^$name\$"; then
      docker logs --follow --tail 50 "$name"
    else
      tail -f "$log_dir/stdout.log" "$log_dir/stderr.log"
    fi
    ;;
  down)
    down
    echo "stopped $name"
    ;;
  remove)
    down
    id=$(gh api "repos/$repo/actions/runners" --jq ".runners[] | select(.name == \"$name\") | .id" 2>/dev/null || true)
    if [ -n "$id" ]; then gh api -X DELETE "repos/$repo/actions/runners/$id"; fi
    rm -f "$plist"
    rm -rf "$svc_dir"
    echo "removed $name"
    ;;
  *)
    sed -n '2,12p' "$0" | sed 's/^# \{0,1\}//' >&2
    exit 2
    ;;
esac
