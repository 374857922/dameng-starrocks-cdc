#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mode="${1:-master}"
case "$mode" in
  master|standalone) flag=--web; default_port=18080; default_data=data ;;
  worker) flag=--worker; default_port=18081; default_data=worker-data ;;
  *) echo "Usage: $0 [standalone|master|worker] [port] [data-dir]" >&2; exit 2 ;;
esac
jar="target/flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT.jar"
libs="target/runtime-libs"
[[ -f "$jar" && -d "$libs" ]] || { echo "Deploy the complete Maven-built runtime bundle first." >&2; exit 1; }
port="${2:-$default_port}"
data="${3:-$default_data}"
umask 077
# JAVA_TOOL_OPTIONS is handled directly by the JVM (heap, TLS trust store, etc).
exec java -Xmx"${CDC_JVM_HEAP:-2g}" -cp "$jar:$libs/flink-cdc-flink2-compat-3.7.0-2.2.jar:$libs/flink-cdc-runtime-3.7.0-2.2.jar:$libs/*" \
    com.dm8.cdc.app.DamengToStarRocksApp "$flag" --port "$port" --data-dir "$data"
