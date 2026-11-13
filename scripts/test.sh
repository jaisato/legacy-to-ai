#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p .local/maven
if [[ $# -eq 0 ]]; then set -- clean verify; fi
# The trusted test process needs the daemon for disposable Testcontainers databases.
# Host networking lets JDBC reach the randomly published test container ports.
docker run --rm --network host --user "$(id -u):$(id -g)" \
 --group-add "$(stat -c %g /var/run/docker.sock)" \
 -e HOME=/tmp -e TESTCONTAINERS_HOST_OVERRIDE=127.0.0.1 \
 -v /var/run/docker.sock:/var/run/docker.sock -v "$PWD:$PWD" -w "$PWD" \
 maven:3.9.11-eclipse-temurin-21@sha256:6fdc855a6ed81d288ca7ca37ac6ff5e9308b612485c0801d70b25a858c83d237 \
 mvn -B -Dmaven.repo.local="$PWD/.local/maven" "$@"
