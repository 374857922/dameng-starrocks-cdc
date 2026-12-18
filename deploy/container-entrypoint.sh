#!/bin/sh
set -eu
umask 077
case "${1:-master}" in
  standalone|master) flag=--web; port=18080 ;;
  worker) flag=--worker; port=18081 ;;
  *) echo "Expected standalone, master or worker" >&2; exit 2 ;;
esac
# JVM does not need write access to application code. DLQ and logs belong in the volume.
cd /var/lib/datasyncpilot
if [ ! -w . ]; then echo 'State volume is not writable by UID 10001' >&2; exit 1; fi
export CDC_DLQ_DIR=/var/lib/datasyncpilot/dlq
base=/opt/datasyncpilot/target
tls_flag=""
case "${CDC_ALLOW_LEGACY_TLS:-false}" in
  true|TRUE|1|yes|YES)
    tls_flag="-Djava.security.properties=/opt/datasyncpilot/deploy/legacy.security"
    ;;
esac
# shellcheck disable=SC2086
exec java "-Xmx${CDC_JVM_HEAP:-2g}" $tls_flag -cp "$base/flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT.jar:$base/runtime-libs/flink-cdc-flink2-compat-3.7.0-2.2.jar:$base/runtime-libs/flink-cdc-runtime-3.7.0-2.2.jar:$base/runtime-libs/*" \
  com.dm8.cdc.app.DamengToStarRocksApp "$flag" --port "$port" --data-dir /var/lib/datasyncpilot
