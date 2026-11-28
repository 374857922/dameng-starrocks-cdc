#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
# Java on Windows (Git Bash/MSYS) needs native paths and ';' between classpath entries.
sep=':'
case "$(uname -s)" in
    MINGW*|MSYS*|CYGWIN*) sep=';'; root="$(cygpath -m "$root")" ;;
esac
runtime="$root/target/vendor/dm-debezium"
vendor="$root/target/vendor/restcloud-debezium"
jar="$vendor/debezium-connector-kingbase-1.9.7.Final-restcloud-compat.jar"
driver="$root/target/runtime-libs/kingbase8-8.6.0.jar"
protobuf="$root/target/runtime-libs/protobuf-java-3.21.9.jar"
if [[ ! -f "$jar" ]]; then
    echo 'Run bash scripts/prepare-restcloud-kingbase-connector.sh first' >&2
    exit 1
fi
if [[ ! -f "$runtime/dependencies/debezium-embedded-1.9.7.Final.jar" || ! -f "$driver" || ! -f "$protobuf" ]]; then
    echo 'Build the application and prepare the isolated Debezium dependencies first' >&2
    exit 1
fi
if [[ $# -ne 1 ]]; then
    echo 'Usage: run-direct-kingbase-capture-worker.sh <connector.properties|--probe>' >&2
    exit 2
fi
classpath="$jar${sep}$driver${sep}$protobuf${sep}$runtime/dependencies/*"
if [[ "$1" == --probe ]]; then
    exec java -cp "$classpath" "$root/tools/dm-debezium/ConnectorProbe.java" kingbase
fi
tools="$root/tools/dm-debezium"
sources=("$tools/DirectCaptureWorker.java" "$tools/DamengLobLookup.java" "$tools/SchemaHistoryState.java")
# Compile once per content (sources, connector JAR, JDK) into a privately built, atomically renamed directory.
key="$({ sha256sum "${sources[@]}" "$jar" | cut -d' ' -f1; javac -version 2>&1; } | sha256sum | cut -c1-32)"
classes="$runtime/worker-classes-kingbase-$key"
if [[ ! -d "$classes" ]]; then
    staging="$(mktemp -d "$runtime/.worker-classes-kingbase-$key.XXXXXX")"
    trap 'rm -rf "$staging"' EXIT
    javac -cp "$classpath" -d "$staging" "${sources[@]}"
    # Another launch may have published the same content first; its directory is equivalent.
    # GNU mv -T renames atomically and refuses to nest; BSD mv lacks -T, so fall back to a plain
    # rename only while the destination is still absent.
    mv -T "$staging" "$classes" 2>/dev/null || { [[ ! -e "$classes" ]] && mv "$staging" "$classes"; } || true
    rm -rf "$staging"
    trap - EXIT
fi
if [[ ! -f "$classes/DirectCaptureWorker.class" ]]; then
    echo "Compiled Kingbase capture worker classes are missing from $classes" >&2
    exit 1
fi
exec java -cp "$classes${sep}$classpath" DirectCaptureWorker "$1"
