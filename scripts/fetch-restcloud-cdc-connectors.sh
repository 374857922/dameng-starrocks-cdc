#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
out="$root/target/vendor/restcloud-debezium"
mkdir -p "$out"
for kind in "${@:-kingbase}"; do
    case "$kind" in
        kingbase) blob=9d2c1dd7f6b6b86ce25dca926212bca3fa97d801 ;;
        tidb) blob=4538f43471ae3263986cc64ae5aa27bdc3b44123 ;;
        *) echo "Unsupported RestCloud connector: $kind" >&2; exit 2 ;;
    esac
    dest="$out/debezium-connector-$kind-1.9.7.Final.jar"
    if [[ ! -f "$dest" || "$(git hash-object "$dest")" != "$blob" ]]; then
        temp="$(mktemp "$out/.download.XXXXXX")"
        trap 'rm -f "$temp"' EXIT
        gh api "repos/374857922/restcloud-etl-v4.3/git/blobs/$blob" --jq .content |
            python3 -c 'import base64, sys; sys.stdout.buffer.write(base64.b64decode(sys.stdin.buffer.read()))' > "$temp"
        [[ "$(git hash-object "$temp")" == "$blob" ]]
        mv "$temp" "$dest"
        trap - EXIT
    fi
    printf '%s\n' "$dest"
done
