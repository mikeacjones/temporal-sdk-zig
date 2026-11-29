#!/bin/sh
# Registers the runner the first time the container starts (its home is a volume, so the
# registration, the work directory and the Rust toolchains outlive the container), then runs it.
set -eu
cd /home/runner/actions-runner
if [ ! -f .runner ]; then
  : "${RUNNER_URL:?the repository URL}" "${RUNNER_TOKEN:?a registration token}" "${RUNNER_NAME:?the runner name}"
  ./config.sh --unattended --replace --url "$RUNNER_URL" --token "$RUNNER_TOKEN" --name "$RUNNER_NAME" --work _work
fi
exec ./run.sh
