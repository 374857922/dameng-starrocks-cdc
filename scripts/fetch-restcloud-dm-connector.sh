#!/usr/bin/env bash
# Fetch the verified RestCloud connector into an ignored local directory.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
blob=8badea63fbe9cfd184e03f6b6ec7f83e16501422
out="$root/target/vendor/dm-debezium"
mkdir -p "$out"
temp="$(mktemp "$out/.download.XXXXXX")"
trap 'rm -f "$temp"' EXIT
gh api "repos/374857922/restcloud-etl-v4.3/git/blobs/$blob" --jq .content |
    python3 -c 'import base64, sys; sys.stdout.buffer.write(base64.b64decode(sys.stdin.buffer.read()))' > "$temp"
if [[ "$(git hash-object "$temp")" != "$blob" ]]; then
    echo 'RestCloud DM connector blob hash mismatch' >&2
    exit 1
fi
jar tf "$temp" | awk '
    $0 == "io/debezium/connector/dm/DMConnector.class" { found = 1 }
    END { exit !found }
'
mv "$temp" "$out/debezium-connector-dm-1.9.7.Final.jar"
printf '%s\n' "$out/debezium-connector-dm-1.9.7.Final.jar"
