#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
runtime="$root/target/vendor/dm-debezium"
connector="$runtime/debezium-connector-dm-1.9.7.Final.jar"
if [[ ! -f "$connector" ]]; then
    bash "$root/scripts/fetch-restcloud-dm-connector.sh"
fi
if [[ "$(git hash-object "$connector")" != 8badea63fbe9cfd184e03f6b6ec7f83e16501422 ]]; then
    echo 'Unexpected RestCloud DM connector hash' >&2
    exit 1
fi
mvn -B -ntp -q -f "$root/tools/dm-debezium/pom.xml" \
    org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy-dependencies \
    -DincludeScope=runtime "-DoutputDirectory=$runtime/dependencies"
java -cp "$connector:$runtime/dependencies/*" "$root/tools/dm-debezium/ConnectorProbe.java"
