#!/usr/bin/env bash
set -euo pipefail
umask 077
: "${CDC_E2E_SOURCE_PASSWORD:?test database password required}"
[[ "${GITHUB_ACTIONS:-}" == true && "${RUNNER_ENVIRONMENT:-}" == github-hosted ]] || { echo 'Use a disposable GitHub-hosted runner, not a production host'; exit 1; }
# Community mirror, exact amd64 digest listed by Docker Hub. Not an official supported distribution.
image='huas/kingbase@sha256:c9e9fdb309b6b18f022e16a8cc4ea91108bf1e609e3ac134e0050a82a01ed5d9'
if [[ -n "${KINGBASE_CI_IMAGE_URL:-}" ]]; then
  : "${KINGBASE_CI_IMAGE_SHA256:?Trusted vendor TAR SHA-256 required}"
  [[ "$KINGBASE_CI_IMAGE_SHA256" =~ ^[a-fA-F0-9]{64}$ && "$KINGBASE_CI_IMAGE_URL" == https://* ]] || { echo 'Invalid vendor archive configuration'; exit 1; }
  tmp="$(mktemp -d)"
  trap 'rm -rf "$tmp"' EXIT
  curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' --connect-timeout 30 --max-time 900 --retry 2 -o "$tmp/kingbase.tar" "$KINGBASE_CI_IMAGE_URL"
  printf '%s  %s\n' "$KINGBASE_CI_IMAGE_SHA256" "$tmp/kingbase.tar" | sha256sum -c -
  docker load -i "$tmp/kingbase.tar"
  image="${KINGBASE_CI_IMAGE_TAG:-kingbase_v008r006c009b0014_single_x86:v1}"
else
  docker pull --platform linux/amd64 "$image"
fi
[[ "$(docker image inspect --format '{{.Architecture}}' "$image")" == amd64 ]] || { echo 'Expected amd64 image'; exit 1; }
for entry in 'dm:8badea63fbe9cfd184e03f6b6ec7f83e16501422' 'kingbase:9d2c1dd7f6b6b86ce25dca926212bca3fa97d801'; do
  name="debezium-connector-${entry%%:*}-1.9.7.Final.jar"
  [[ "$(git hash-object "vendor/$name")" == "${entry#*:}" ]] || { echo "Vendor connector hash mismatch: $name"; exit 1; }
done
# Run the DB directly as its unprivileged account, not systemd. Do not use --privileged,
# host mounts, host networking, or the Docker socket. A valid bundled license is required.
docker run -d --name dsp-kingbase --user kingbase --cap-drop ALL \
  --security-opt no-new-privileges --pids-limit 512 --memory 3g --shm-size 256m \
  -p 127.0.0.1:54321:54321 -e "DSP_DB_PASSWORD=$CDC_E2E_SOURCE_PASSWORD" \
  --entrypoint /bin/bash "$image" -ec '
    umask 077
    bin=/home/kingbase/install/kingbase/bin
    export PATH="$bin:$PATH" LD_LIBRARY_PATH="/home/kingbase/install/kingbase/lib:${LD_LIBRARY_PATH:-}"
    d="$(mktemp -d /tmp/dsp-kb.XXXXXX)"
    printf "%s\n" "$DSP_DB_PASSWORD" > "$d/pw"
    "$bin/initdb" -D "$d/data" -U system --pwfile="$d/pw" -E UTF8 --locale=C -m pg --auth-host=md5 --auth-local=trust
    rm -f "$d/pw"
    unset DSP_DB_PASSWORD
    exec "$bin/kingbase" -D "$d/data" -p 54321 -c "listen_addresses=*" -c wal_level=logical -c max_replication_slots=10 -c max_wal_senders=10
  ' >/dev/null
ksql(){ docker exec -u kingbase -e "PGPASSWORD=$CDC_E2E_SOURCE_PASSWORD" -e "KINGBASE_PASSWORD=$CDC_E2E_SOURCE_PASSWORD" dsp-kingbase /home/kingbase/install/kingbase/bin/ksql -X -h 127.0.0.1 -p 54321 -U system -d "$@"; }
ready=0
for i in $(seq 1 120); do
  if ksql template1 -Atc 'SELECT 1' 2>/dev/null | grep -qx 1; then ready=1; break; fi
  [[ "$(docker inspect --format '{{.State.Running}}' dsp-kingbase)" == true ]] || break
  sleep 3
done
[[ "$ready" == 1 ]] || { echo 'Kingbase readiness failed; verify initdb, image and test license validity'; exit 1; }
if ! ksql test -Atc 'SELECT 1' | grep -qx 1; then
  ksql template1 -v ON_ERROR_STOP=1 -c 'CREATE DATABASE test'
fi
ksql test -Atc 'SELECT version()'
ksql test -Atc 'SHOW wal_level' | grep -qx logical
# PG compatibility mode may expose pg_* names instead of sys_*.
# Discover the matching pair rather than swallowing a real plugin/permission failure.
functions="$(ksql test -v ON_ERROR_STOP=1 -Atc "SELECT DISTINCT proname FROM pg_proc WHERE proname IN ('pg_create_logical_replication_slot','pg_drop_replication_slot','sys_create_logical_replication_slot','sys_drop_replication_slot')")"
if grep -qx pg_create_logical_replication_slot <<<"$functions" && grep -qx pg_drop_replication_slot <<<"$functions"; then
  create=pg_create_logical_replication_slot; drop=pg_drop_replication_slot
elif grep -qx sys_create_logical_replication_slot <<<"$functions" && grep -qx sys_drop_replication_slot <<<"$functions"; then
  create=sys_create_logical_replication_slot; drop=sys_drop_replication_slot
else
  echo 'No supported logical replication slot function pair'; exit 1
fi
echo "Using $create / $drop"
ksql test -v ON_ERROR_STOP=1 -Atc "SELECT slot_name FROM $create('dsp_ci_probe','syslogical_output')" | grep -qx dsp_ci_probe
ksql test -v ON_ERROR_STOP=1 -c "SELECT $drop('dsp_ci_probe')"
echo 'Kingbase actual server and syslogical_output slot preflight passed'
