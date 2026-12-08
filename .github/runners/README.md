# Self-hosted runners

The arm64 jobs of every workflow run on the maintainer's Apple-silicon Mac, on two ephemeral self-hosted GitHub Actions runners registered to this repository. The x86_64 jobs (Linux gnu and musl, Intel macOS, the Linux samples run and the Linux release smoke test) run on GitHub-hosted runners, because that Mac can't run them natively.

| Runner | `runs-on` | Runs |
| --- | --- | --- |
| macOS arm64, a launch agent in `~/actions-runner/temporal-sdk-zig` | `[self-hosted, macOS, ARM64]` | the `aarch64-macos` rows, the macOS samples run, ci.yml's `check` and `changelog` jobs, and the jobs of release.yml and core-bundles.yml that aren't tied to another target, including the ones that publish |
| Linux arm64, an ephemeral Docker container `temporal-sdk-zig-runner-linux-arm64` on OrbStack | `[self-hosted, Linux, ARM64]` | the `aarch64-linux-gnu` and `aarch64-linux-musl` rows of ci.yml and core-bundles.yml |

Each runner runs one job at a time with `--ephemeral`, discards all job state when the job exits, and re-registers a fresh instance for the next job.

## What a job can rely on

- The macOS runner runs as the logged-in user with that user's PATH: OrbStack, Homebrew, rustup, `gh`, Docker. Jobs must not use `sudo` there. Each job runs in a fresh `_work` directory with `CARGO_HOME` pointed at an ephemeral per-job directory (`.job-scratch/cargo`), and both are wiped when the job finishes, so `actions/cache` never reads or writes the user's own `~/.cargo`.
- The Linux runner is the image in `linux-arm64/`: Ubuntu 24.04, as GitHub's `ubuntu-24.04-arm` runners are, with the packages its Dockerfile lists, rustup with the pinned toolchain and musl target preinstalled, and passwordless `sudo`. Each job runs in a brand-new `docker run --rm` container with no persistent volume, so nothing accumulates across runs.
- `ci.yml` and `samples.yml` restore and save their `zig-pkg`, `sdk-core` Cargo, and `.zig-cache` caches through `actions/cache` on every platform alike.

## Outside contributors

A self-hosted runner runs whatever a workflow says, on that machine, and this repository is public. Settings, Actions, General, "Approval for running fork pull request workflows" is therefore set to require approval for all external contributors. Don't relax it while any job is self-hosted, and read a fork's changes to `.github/` and the build scripts before approving its run.

## Managing the runners

The macOS runner: `./svc.sh status|stop|start|uninstall` in `~/actions-runner/temporal-sdk-zig`. It starts at login and loops one `--ephemeral` registration per job.

The Linux runner: `linux-arm64/runner.sh up|status|logs|down|remove`. `up` builds the image and installs/starts the launch agent `actions.runner.mikeacjones-temporal-sdk-zig.linux-arm64` in `~/actions-runner/temporal-sdk-zig-linux-arm64`, which starts a fresh `docker run --rm` `--ephemeral` container for each job; it needs OrbStack (with `app.start_at_login` enabled) and a `gh` signed in with admin access to the repository. A changed Dockerfile reaches the next job after `runner.sh up`. A job may use up to `RUNNER_MEMORY` (16g unless set when `up` runs, what GitHub's `ubuntu-24.04-arm` runners have) of Docker's memory, so OrbStack needs that much to spare beside whatever else it runs.
