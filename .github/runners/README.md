# Self-hosted runners

The arm64 jobs of every workflow run on the maintainer's Apple-silicon Mac, on two self-hosted GitHub Actions runners registered to this repository. The x86_64 jobs (Linux gnu and musl, Intel macOS, the Linux samples run and the Linux release smoke test) run on GitHub-hosted runners, because that Mac can't run them natively.

| Runner | `runs-on` | Runs |
| --- | --- | --- |
| macOS arm64, a launch agent in `~/actions-runner/temporal-sdk-zig` | `[self-hosted, macOS, ARM64]` | the `aarch64-macos` rows, the macOS samples run, ci.yml's `check` and `changelog` jobs, and the jobs of release.yml and core-bundles.yml that aren't tied to another target, including the ones that publish |
| Linux arm64, the Docker container `temporal-sdk-zig-runner-linux-arm64` | `[self-hosted, Linux, ARM64]` | the `aarch64-linux-gnu` and `aarch64-linux-musl` rows of ci.yml and core-bundles.yml |

Each runner runs one job at a time, so a workflow's jobs for one runner run in turn.

## What a job can rely on

- The macOS runner runs as the logged-in user with that user's PATH: Homebrew, rustup, `gh`, Docker. Jobs must not use `sudo` there.
- The Linux runner is the image in `linux-arm64/`: Ubuntu 24.04, as GitHub's `ubuntu-24.04-arm` runners are, with the packages its Dockerfile lists, rustup, and passwordless `sudo`. A job that needs another package installs it itself, as it would on a hosted runner, or adds it to the Dockerfile.
- A workspace is kept between runs. ci.yml and samples.yml check out with `clean: false` on these runners and build on the `.zig-cache` the last run left, so they skip the `actions/cache` steps: restoring one would unpack into the user's own `~/.cargo`, and saving one would upload it. ci.yml empties the Zig cache once it passes 20 GiB. release.yml and core-bundles.yml check out clean, which empties that cache, so the next CI run on that runner rebuilds the core.

## Outside contributors

A self-hosted runner runs whatever a workflow says, on that machine, and this repository is public. Settings, Actions, General, "Approval for running fork pull request workflows" is therefore set to require approval for all external contributors. Don't relax it while any job is self-hosted, and read a fork's changes to `.github/` and the build scripts before approving its run.

## Managing the runners

The macOS runner: `./svc.sh status|stop|start|uninstall` in `~/actions-runner/temporal-sdk-zig`. It starts at login.

The Linux runner: `linux-arm64/runner.sh up|status|logs|down|remove`. `up` builds the image and starts the container, registering the runner the first time; it needs Docker and a `gh` signed in with admin access to the repository. The container's home directory is the Docker volume `temporal-sdk-zig-runner-linux-arm64-home`, which holds the registration, the workspace and the Rust toolchains, so `down` and `up` keep them, and a changed Dockerfile reaches an existing runner only after `remove` and `up`. The container restarts with Docker; while Docker isn't running, the Linux arm64 jobs wait in the queue. A job may use up to `RUNNER_MEMORY` (16g unless set when `up` runs, what GitHub's `ubuntu-24.04-arm` runners have) of Docker's memory, so Docker needs that much to spare beside whatever else it runs.
