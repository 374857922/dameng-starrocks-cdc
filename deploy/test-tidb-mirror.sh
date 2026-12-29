#!/usr/bin/env bash
# Disposable local TiDB. Use TIDB_IMAGE for an authorized enterprise image with the same entrypoint.
set -euo pipefail
cd "$(dirname "$0")/.."
image=${TIDB_IMAGE:-pingcap/tidb:v7.1.6}
cid=$(docker run --platform "${TIDB_PLATFORM:-linux/amd64}" -d -p 127.0.0.1::4000 "$image")
trap 'docker rm -f "$cid" >/dev/null' EXIT
port=$(docker port "$cid" 4000/tcp)
export DSP_TEST_TIDB_PORT=${port##*:}
export DSP_MIRROR_SCALE=${DSP_MIRROR_SCALE:-false}
for attempt in {1..60}; do
    if (exec 3<>"/dev/tcp/127.0.0.1/$DSP_TEST_TIDB_PORT"; read -r -t 2 -n 1 _ <&3) 2>/dev/null; then
        exec_ready=true
        break
    fi
    sleep 1
done
if [[ ${exec_ready:-false} != true ]]; then
    docker logs --tail 20 "$cid"
    exit 1
fi
mvn -Dinvoker.skip=true -Dtest=TiDbMirrorTest test "$@"
