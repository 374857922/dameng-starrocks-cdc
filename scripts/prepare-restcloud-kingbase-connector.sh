#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
asm="$root/target/vendor/dm-debezium/dependencies/asm-9.7.1.jar"
if [[ ! -f "$asm" ]]; then
    echo 'Prepare the isolated Debezium runtime dependencies first (see README)' >&2
    exit 1
fi
original="$(bash "$root/scripts/fetch-restcloud-cdc-connectors.sh" kingbase)"
output="${original%.jar}-restcloud-compat.jar"
java -cp "$asm" "$root/tools/dm-debezium/RestCloudCompatibility.java" "$original" "$output" kingbase --jar
printf '%s\n' "$output"
