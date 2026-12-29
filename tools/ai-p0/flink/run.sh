#!/usr/bin/env bash
set -euo pipefail
jar=$(realpath "${1:?Pass the packaged streamcraft-core.jar}")
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
# No inherited target, auth, proxy or JVM options in either Java process.
env -i PATH="$PATH" HOME="$work" javac -proc:none -cp "$jar" -d "$work" "$(dirname "$0")/FlinkProbe.java"
(
    cd "$work"
    env -i PATH="$PATH" HOME="$PWD" timeout 150s java -Xmx768m -XX:ActiveProcessorCount=2 -Djava.io.tmpdir="$PWD" -cp ".:$jar" FlinkProbe "$jar"
)
