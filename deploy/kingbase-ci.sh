#!/usr/bin/env bash
set -euo pipefail
umask 077
# Vendor inputs must be obtained from authorized sources; never download unknown mirrors.
: "${KINGBASE_CI_IMAGE_URL:?BLOCKED: authorized Kingbase Docker TAR HTTPS URL not configured}"
: "${KINGBASE_CI_IMAGE_SHA256:?BLOCKED: trusted Kingbase TAR SHA-256 not configured}"
: "${KINGBASE_CI_CONNECTOR_URL:?BLOCKED: authorized RestCloud connector HTTPS URL not configured}"
: "${CDC_E2E_SOURCE_PASSWORD:?test database password required}"
image="${KINGBASE_CI_IMAGE_TAG:-kingbase_v008r006c009b0014_single_x86:v1}"
[[ "$KINGBASE_CI_IMAGE_SHA256" =~ ^[a-fA-F0-9]{64}$ ]] || { echo 'Invalid image SHA-256'; exit 1; }
[[ "$KINGBASE_CI_IMAGE_URL" == https://* && "$KINGBASE_CI_CONNECTOR_URL" == https://* ]] || { echo 'HTTPS vendor inputs required'; exit 1; }
# The official image uses systemd/privileged startup. Restrict this to a disposable hosted runner.
[[ "${GITHUB_ACTIONS:-}" == true && "${RUNNER_ENVIRONMENT:-}" == github-hosted ]] || { echo 'Use a disposable GitHub-hosted runner, not a production host'; exit 1; }
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
download(){ curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' --connect-timeout 30 --max-time 900 --retry 2 -o "$2" "$1"; }
download "$KINGBASE_CI_IMAGE_URL" "$tmp/kingbase.tar"
printf '%s  %s\n' "$KINGBASE_CI_IMAGE_SHA256" "$tmp/kingbase.tar" | sha256sum -c -
download "$KINGBASE_CI_CONNECTOR_URL" "$tmp/connector.jar"
expected=9d2c1dd7f6b6b86ce25dca926212bca3fa97d801
actual="$(git hash-object "$tmp/connector.jar")"
[[ "$actual" == "$expected" ]] || { echo 'RestCloud connector hash mismatch; refusing to run'; exit 1; }
mkdir -p target/vendor
install -m 600 "$tmp/connector.jar" target/vendor/debezium-connector-kingbase-1.9.7.Final.jar
docker load -i "$tmp/kingbase.tar"
[[ "$(docker image inspect --format '{{.Architecture}}' "$image")" == amd64 ]] || { echo 'Expected authorized amd64 image'; exit 1; }
# No host-directory/Docker-socket mounts or download credentials in the database container.
docker run -dit --privileged --name dsp-kingbase \
  -p 127.0.0.1:54321:54321 \
  -e NEED_START=yes -e DB_USER=system -e "DB_PASSWORD=$CDC_E2E_SOURCE_PASSWORD" \
  -e DB_MODE=pg -e ENABLE_CI=no -e ENCODING=utf8 \
  "$image" /usr/sbin/init >/dev/null
ksql(){ docker exec -u kingbase -e "PGPASSWORD=$CDC_E2E_SOURCE_PASSWORD" -e "KINGBASE_PASSWORD=$CDC_E2E_SOURCE_PASSWORD" dsp-kingbase /home/kingbase/install/kingbase/bin/ksql -X -h 127.0.0.1 -p 54321 -U system -d test -v ON_ERROR_STOP=1 "$@"; }
ready(){
  for i in $(seq 1 120); do
    if ksql -Atc 'SELECT 1' 2>/dev/null | grep -qx 1; then return 0; fi
    sleep 3
  done
  echo 'Kingbase readiness failed; check image initialization and license validity'
  return 1
}
ready
ksql -Atc 'SELECT version()'
ksql -c "ALTER SYSTEM SET wal_level = 'logical'"
ksql -c 'ALTER SYSTEM SET max_replication_slots = 10'
ksql -c 'ALTER SYSTEM SET max_wal_senders = 10'
docker restart dsp-kingbase >/dev/null
ready
ksql -Atc 'SHOW wal_level' | grep -qx logical
ksql -Atc "SELECT slot_name FROM sys_create_logical_replication_slot('dsp_ci_probe','syslogical_output')" | grep -qx dsp_ci_probe
ksql -c "SELECT sys_drop_replication_slot('dsp_ci_probe')"
echo 'Kingbase actual server and syslogical_output slot preflight passed'
