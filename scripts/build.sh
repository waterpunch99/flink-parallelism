#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p .build-cache target
docker run --rm --pull=never --label org.flink-parallelism.build=maven \
  --cpus 2 --memory 2g --memory-swap 2g --pids-limit 256 \
  --user "$(id -u):$(id -g)" -v "$PWD:/project" -w /project --entrypoint bash \
  maven@sha256:82e47241881f23ad774f5db8829efca15758e8fdb5b1d64ea9f8d6420a85068e \
  -ec 'timeout 275 mvn -B -ntp -Dmaven.repo.local=/project/.build-cache package \
    org.apache.maven.plugins:maven-dependency-plugin:3.8.1:tree -DoutputFile=target/dependencies.txt
    timeout 15 java -cp target/test-classes:target/classes bench.WorkloadProbe'
