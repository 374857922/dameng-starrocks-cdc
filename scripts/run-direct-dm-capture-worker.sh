#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
if [[ $# -ne 1 ]]; then
    echo 'Usage: run-direct-dm-capture-worker.sh <connector.properties>' >&2
    exit 2
fi
runtime="$root/target/vendor/dm-debezium"
connector="$runtime/debezium-connector-dm-1.9.7.Final.jar"
if [[ ! -f "$connector" || ! -f "$runtime/dependencies/asm-9.7.1.jar" || ! -f "$runtime/dependencies/slf4j-simple-1.7.36.jar" || ! -f "$runtime/dependencies/ojdbc8-19.3.0.0.jar" ]]; then
    bash "$root/scripts/probe-restcloud-dm-connector.sh" >&2
fi
if [[ "$(git hash-object "$connector")" != 8badea63fbe9cfd184e03f6b6ec7f83e16501422 ]]; then
    echo 'Unexpected RestCloud DM connector hash' >&2
    exit 1
fi
classes="$runtime/worker-classes"
mkdir -p "$classes"
classpath="$connector:$runtime/dependencies/*"
javac -cp "$classpath" -d "$classes" "$root/tools/dm-debezium/DirectCaptureWorker.java" "$root/tools/dm-debezium/DamengLobLookup.java"
java -cp "$classpath" "$root/tools/dm-debezium/RestCloudCompatibility.java" "$connector" "$classes"
exec java "-Dorg.slf4j.simpleLogger.log.io.debezium.connector.dm=${CDC_DM_DEBEZIUM_LOG_LEVEL:-info}" -cp "$classes:$classpath" DirectCaptureWorker "$1"
