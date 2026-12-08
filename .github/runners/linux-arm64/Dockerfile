# The image of the project's self-hosted Linux arm64 runner: Ubuntu 24.04, as GitHub's
# ubuntu-24.04-arm runners are, with what the workflows' Linux jobs use. The workflows install
# Zig (setup-zig) and the pinned Rust toolchain themselves. See README.md in this directory.
FROM ubuntu:24.04

ARG RUNNER_VERSION=2.338.2
ARG RUNNER_SHA256=670adb2f268fe21dcbb58b3db0e0aa9d5b3bddfe2c651481336e561ff86de945

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update -qq \
 && apt-get install -y -qq --no-install-recommends \
      ca-certificates curl xz-utils zstd unzip git gh jq file sudo \
      build-essential cmake pkg-config clang perl python3 musl-tools gdb \
 && rm -rf /var/lib/apt/lists/*

# Jobs install packages with sudo, as they do on a GitHub-hosted runner.
RUN useradd --create-home --shell /bin/bash runner \
 && echo 'runner ALL=(ALL) NOPASSWD:ALL' > /etc/sudoers.d/runner

RUN mkdir /home/runner/actions-runner \
 && cd /home/runner/actions-runner \
 && curl -fsSL -o runner.tar.gz "https://github.com/actions/runner/releases/download/v${RUNNER_VERSION}/actions-runner-linux-arm64-${RUNNER_VERSION}.tar.gz" \
 && echo "${RUNNER_SHA256}  runner.tar.gz" | sha256sum -c - \
 && tar xzf runner.tar.gz && rm runner.tar.gz \
 && ./bin/installdependencies.sh \
 && rm -rf /var/lib/apt/lists/* \
 && chown -R runner:runner /home/runner

USER runner
WORKDIR /home/runner/actions-runner
ENV PATH=/home/runner/.cargo/bin:$PATH
RUN curl -fsSL https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain 1.95 -t aarch64-unknown-linux-musl

COPY --chmod=755 entrypoint.sh /entrypoint.sh
ENTRYPOINT ["/entrypoint.sh"]
