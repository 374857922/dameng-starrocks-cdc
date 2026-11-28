#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
# Java on Windows (Git Bash/MSYS) needs native paths and ';' between classpath entries.
sep=':'
case "$(uname -s)" in
    MINGW*|MSYS*|CYGWIN*) sep=';'; root="$(cygpath -m "$root")" ;;
esac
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
classpath="$connector${sep}$runtime/dependencies/*"
tools="$root/tools/dm-debezium"
sources=("$tools/DirectCaptureWorker.java" "$tools/DamengLobLookup.java" "$tools/SchemaHistoryState.java")
# Compile once per content: worker sources, the patcher, the connector JAR and the JDK. The directory is
# built privately and renamed into place, so concurrent launches never load a partial class.
key="$({ sha256sum "${sources[@]}" "$tools/RestCloudCompatibility.java" "$connector" | cut -d' ' -f1; javac -version 2>&1; } | sha256sum | cut -c1-32)"
classes="$runtime/worker-classes-dm-$key"
if [[ ! -d "$classes" ]]; then
    staging="$(mktemp -d "$runtime/.worker-classes-dm-$key.XXXXXX")"
    trap 'rm -rf "$staging"' EXIT
    javac -cp "$classpath" -d "$staging" "${sources[@]}"
    java -cp "$classpath" "$tools/RestCloudCompatibility.java" "$connector" "$staging"
    # Another launch may have published the same content first; its directory is equivalent.
    # GNU mv -T renames atomically and refuses to nest; BSD mv lacks -T, so fall back to a plain
    # rename only while the destination is still absent.
    mv -T "$staging" "$classes" 2>/dev/null || { [[ ! -e "$classes" ]] && mv "$staging" "$classes"; } || true
    rm -rf "$staging"
    trap - EXIT
fi
if [[ ! -f "$classes/DirectCaptureWorker.class" ]]; then
    echo "Compiled DM capture worker classes are missing from $classes" >&2
    exit 1
fi
exec java "-Dorg.slf4j.simpleLogger.log.io.debezium.connector.dm=${CDC_DM_DEBEZIUM_LOG_LEVEL:-info}" -cp "$classes${sep}$classpath" DirectCaptureWorker "$1"
