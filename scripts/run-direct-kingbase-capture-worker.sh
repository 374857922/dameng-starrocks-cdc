#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
runtime="$root/target/vendor/dm-debezium"
vendor="$root/target/vendor/restcloud-debezium"
jar="$vendor/debezium-connector-kingbase-1.9.7.Final-restcloud-compat.jar"
driver="$root/target/runtime-libs/kingbase8-8.6.0.jar"
protobuf="$root/target/runtime-libs/protobuf-java-3.21.9.jar"
if [[ ! -f "$jar" ]]; then
    echo 'Run bash scripts/prepare-restcloud-kingbase-connector.sh first' >&2
    exit 1
fi
if [[ ! -f "$runtime/dependencies/debezium-embedded-1.9.7.Final.jar" || ! -f "$driver" || ! -f "$protobuf" ]]; then
    echo 'Build the application and prepare the isolated Debezium dependencies first' >&2
    exit 1
fi
if [[ $# -ne 1 ]]; then
    echo 'Usage: run-direct-kingbase-capture-worker.sh <connector.properties|--probe>' >&2
    exit 2
fi
classpath="$jar:$driver:$protobuf:$runtime/dependencies/*"
if [[ "$1" == --probe ]]; then
    exec java -cp "$classpath" "$root/tools/dm-debezium/ConnectorProbe.java" kingbase
fi
classes="$(dirname "$1")/worker-classes"
mkdir -p "$classes"
javac -cp "$classpath" -d "$classes" "$root/tools/dm-debezium/DirectCaptureWorker.java" "$root/tools/dm-debezium/DamengLobLookup.java"
exec java -cp "$classes:$classpath" DirectCaptureWorker "$1"
