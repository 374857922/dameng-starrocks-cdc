#!/usr/bin/env bash
# CI-only Linux Docker smoke. Never operate on an existing production project.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
tmp="$(mktemp -d)"
project="dsp-smoke-$(openssl rand -hex 5)"
image="$project:ci"
compose=(docker compose --project-name "$project" --env-file "$tmp/docker.env")
standalone=()
cluster=()
cleanup() {
  rc=$?
  # Collect diagnostics before either Compose layout removes shared-project containers.
  if [[ $rc -ne 0 ]]; then
    docker ps -a --filter "label=com.docker.compose.project=$project" || true
    for cid in $(docker ps -aq --filter "label=com.docker.compose.project=$project"); do
      docker inspect -f '{{.Name}} {{.State.Status}} {{.State.ExitCode}} {{.State.Error}}' "$cid" || true
      docker logs --tail=100 "$cid" || true
    done
  fi
  if [[ ${#cluster[@]} -gt 0 ]]; then
    "${cluster[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  fi
  if [[ ${#standalone[@]} -gt 0 ]]; then
    "${standalone[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  fi
  docker image rm "$image" >/dev/null 2>&1 || true
  rm -rf "$tmp"
  exit "$rc"
}
trap cleanup EXIT
python3 -m zipfile -e "$root/target/dist/datasyncpilot-runtime.zip" "$tmp/runtime"
cd "$tmp/runtime/datasyncpilot"
docker build -f deploy/Dockerfile -t "$image" .
mkdir -p "$tmp/vendor" "$tmp/tls-a" "$tmp/tls-b"
chmod 755 "$tmp/vendor"
token_a="$(openssl rand -hex 32)"
token_b="$(openssl rand -hex 32)"
password="$(openssl rand -hex 24)"
trustpass="$(openssl rand -hex 16)"
for node in a b; do
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=worker-$node" \
    -addext "subjectAltName=DNS:worker-$node" \
    -keyout "$tmp/tls-$node/key.pem" -out "$tmp/tls-$node/fullchain.pem" >/dev/null 2>&1
  keytool -importcert -noprompt -alias "worker-$node" -file "$tmp/tls-$node/fullchain.pem" \
    -keystore "$tmp/truststore.p12" -storetype PKCS12 -storepass "$trustpass" >/dev/null 2>&1
done
chmod 644 "$tmp/truststore.p12"
cp deploy/container-nodes.example.json "$tmp/nodes.json"
chmod 644 "$tmp/nodes.json"
umask 077
printf 'CDC_ADMIN_INITIAL_PASSWORD=%s\nCDC_JVM_HEAP=512m\n' "$password" > "$tmp/standalone.env"
printf 'CDC_ADMIN_INITIAL_PASSWORD=%s\nCDC_JVM_HEAP=512m\nDSP_WORKER_A_TOKEN=%s\nDSP_WORKER_B_TOKEN=%s\nJAVA_TOOL_OPTIONS=-Djavax.net.ssl.trustStore=/etc/datasyncpilot/truststore.p12 -Djavax.net.ssl.trustStorePassword=%s\n' \
  "$password" "$token_a" "$token_b" "$trustpass" > "$tmp/master.env"
printf 'CDC_WORKER_TOKEN=%s\nCDC_WORKER_CAPACITY=2\nCDC_JVM_HEAP=512m\n' "$token_a" > "$tmp/worker-a.env"
printf 'CDC_WORKER_TOKEN=%s\nCDC_WORKER_CAPACITY=2\nCDC_JVM_HEAP=512m\n' "$token_b" > "$tmp/worker-b.env"
# Select a free test-only loopback port.
web_port="$(python3 -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1]);s.close()')"
cat > "$tmp/docker.env" <<EOF
DSP_IMAGE=$image
DSP_WEB_PORT=$web_port
DSP_VENDOR_DIR=$tmp/vendor
DSP_MASTER_ENV=$tmp/master.env
DSP_NODES_FILE=$tmp/nodes.json
DSP_TRUSTSTORE=$tmp/truststore.p12
DSP_WORKER_A_ENV=$tmp/worker-a.env
DSP_WORKER_B_ENV=$tmp/worker-b.env
DSP_WORKER_A_TLS=$tmp/tls-a
DSP_WORKER_B_TLS=$tmp/tls-b
DSP_WORKER_ENV=$tmp/worker-a.env
DSP_WORKER_TLS=$tmp/tls-a
DSP_WORKER_BIND_IP=127.0.0.1
EOF
sed "s|^DSP_MASTER_ENV=.*|DSP_MASTER_ENV=$tmp/standalone.env|" "$tmp/docker.env" > "$tmp/standalone-docker.env"
standalone=(docker compose --project-name "$project" --env-file "$tmp/standalone-docker.env" -f deploy/compose.standalone.yaml)
cluster=("${compose[@]}" -f deploy/compose.master.yaml -f deploy/compose.cluster.yaml)
"${standalone[@]}" config --quiet
"${cluster[@]}" config --quiet
"${compose[@]}" -f deploy/compose.worker.yaml config --quiet
health() {
  for i in $(seq 1 45); do
    if curl --noproxy '*' -fsS --max-time 3 "http://127.0.0.1:$web_port/api/health" 2>/dev/null | grep -q '"UP"'; then return 0; fi
    sleep 1
  done
  return 1
}
"${standalone[@]}" up -d
health
"${standalone[@]}" exec -T standalone sh -c 'test "$(id -u)" = 10001 && test -w /var/lib/datasyncpilot && test -f /var/lib/datasyncpilot/platform-store.json'
"${standalone[@]}" restart standalone
health
"${standalone[@]}" down -v
"${cluster[@]}" up -d
health
probe_worker() {
  local node="$1" token="$2" ip container
  container="$("${cluster[@]}" ps -q "worker-$node")"
  ip="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$container")"
  test -n "$ip"
  for i in $(seq 1 45); do
    if curl --noproxy '*' -fsS --max-time 3 --resolve "worker-$node:18443:$ip" \
      --cacert "$tmp/tls-$node/fullchain.pem" -H "Authorization: Bearer $token" \
      -H 'Content-Type: application/json' -d '{}' "https://worker-$node:18443/worker/health" 2>/dev/null \
      | python3 -c 'import json,sys;x=json.load(sys.stdin);assert x["nodeId"]==sys.argv[1] and x["metrics"]["processors"]>0' "worker-$node" 2>/dev/null; then return 0; fi
    sleep 1
  done
  return 1
}
probe_worker a "$token_a"
probe_worker b "$token_b"
"${cluster[@]}" restart master
health
probe_worker a "$token_a"
probe_worker b "$token_b"
echo "PASS: non-root standalone, persisted restart, two authenticated TLS Worker containers and master restart"
