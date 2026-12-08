#!/bin/sh
# Registers an ephemeral one-job runner for this container, runs one job, unregisters, and
# exits so `docker run --rm` discards the container filesystem completely.
set -eu
cd /home/runner/actions-runner
: "${RUNNER_URL:?the repository URL}" "${RUNNER_TOKEN:?a registration token}" "${RUNNER_NAME:?the runner name}"
./config.sh --unattended --ephemeral --replace --url "$RUNNER_URL" --token "$RUNNER_TOKEN" --name "$RUNNER_NAME" --work _work
exec ./run.sh
