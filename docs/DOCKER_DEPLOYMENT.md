# DataSyncPilot V0.4.1 container and node operations

## Image build / offline transfer

Build the verified application first: `mvn -B -ntp clean verify`, then `python deploy/package-runtime.py`. Extract target/dist/datasyncpilot-runtime.zip to an empty directory. From the extracted datasyncpilot directory run:

```sh
docker build -f deploy/Dockerfile -t datasyncpilot:0.4.1 .
docker pull nginx:1.28-alpine
docker image save datasyncpilot:0.4.1 nginx:1.28-alpine -o datasyncpilot-images.tar
```

Pull/build both base images in the connected build environment before air-gap transfer; pin approved digests and scan licenses/vulnerabilities for production. On offline hosts `docker image load -i datasyncpilot-images.tar`. No vendor capture binaries, passwords or database state in the image. UID/GID 10001 runs the JVM, named volumes retain encrypted state/checkpoints. Ensure mounted vendor directory (can be empty), node file and truststore are readable by UID 10001; restrict secret files and host Docker access. Do not run docker compose down -v unless deliberate data destruction is intended. Back up volumes while quiesced.

## Configure

Copy deploy/docker-config.example.env to a private interpolation env file. Fill absolute host paths, create files/directories before running Compose. Master env (separate protected file): CDC_ADMIN_INITIAL_PASSWORD (strong unique initial password), CDC_JVM_HEAP, and when using workers DSP_WORKER_A_TOKEN / DSP_WORKER_B_TOKEN matching worker tokens; set JAVA_TOOL_OPTIONS=-Djavax.net.ssl.trustStore=/etc/datasyncpilot/truststore.p12 -Djavax.net.ssl.trustStorePassword=<truststore-password>. The truststore must contain the private CA and be accessible to the master container. A Worker env contains CDC_WORKER_TOKEN (unique random 32+ characters), CDC_WORKER_CAPACITY and CDC_JVM_HEAP; for remote worker also CDC_WORKER_ID. Generate tokens using openssl rand -hex 32. Do not use example placeholders or reuse tokens. Do not expose environment variables via diagnostic logs; Docker host administrators can read them.

### Standalone

```sh
docker compose --env-file /etc/datasyncpilot/docker.env -f deploy/compose.standalone.yaml up -d
```

Console published only on host loopback. Use an authenticated management reverse proxy/VPN for remote access.

### Single host, Master + 2 Worker containers

Copy container-nodes.example.json as the configured nodes file. Issue separate server TLS certificates with SAN worker-a and worker-b respectively (DNS service names) from the trusted private CA; place fullchain.pem and key.pem in the corresponding TLS directories. Nginx sidecars share Worker network namespaces: Java still listens only on loopback, and only HTTPS 18443 listens on bridge networks. No worker ports published to host in this layout. Keep the bridge isolated from untrusted containers.

```sh
docker compose --env-file /etc/datasyncpilot/docker.env -f deploy/compose.master.yaml -f deploy/compose.cluster.yaml up -d
```

### Multiple hosts

Run compose.master.yaml at the controller and compose.worker.yaml at each worker host, using separate volume names/host directories, unique node IDs and per-node tokens. Master nodes file uses actual private DNS and port, certificate SAN matches it. Publish TLS port only on a private host interface, restrict the firewall to controller IP (Docker-published ports require Docker-aware firewall rules, not just UFW); replace the example nginx config with explicit allowlists/mTLS where appropriate. Never publish Worker plaintext 18081. If a Worker container is recreated, recreate its proxy too to attach to the new namespace. Master can coexist with embedded tasks. The same task cannot be active on different placements. Use one Master only.

## Monitoring / maintenance

Master probes configured HTTPS/loopback endpoints every 10 seconds after a probe round ends; 45 seconds without a completed observation becomes UNKNOWN. OFFLINE indicates a failed probe, lastSeenAt records the last successful observation. On-demand fresh probing remains required for initial admission, not cached status. Metrics include processor count, JVM heap/uptime, OS and JVM CPU, available memory and data-directory filesystem space where the JVM/OS support them. Missing values are omitted; container values can reflect cgroups or host/filesystem characteristics. These are advisory, not hard memory or CPU admission limits.

GET /api/workers returns cached observations (requires normal login). PUT /api/workers/{id}/maintenance with {"enabled":true} requires ADMIN and persists the maintenance flag in the controller ledger. Both first-time scheduling and restarting a pinned job on that node are blocked; current jobs continue. Stop them normally, verify terminal states and checkpoint, then maintain the node. Restore admission explicitly with enabled=false. No automatic job cancellation or migration, no force release of UNKNOWN assignments. The flag is enforced by the single trusted Master, not by arbitrary direct Worker clients. Never grant another client a worker token.

## Limits and next steps

Static trusted registry, no unauthenticated registration, no multi-controller consensus, no storage-level fencing. Shared checkpoint relocation (MinIO/HDFS) and automatic failover require actual state-compatibility and sink fencing tests; do not edit assignment files or start duplicates on another node. Docker deployment templates require real source/target integration validation. See DEPLOYMENT.md for non-container modes.

Linux CI builds the runtime image, launches standalone and a controller with two TLS Worker sidecars, probes the authenticated worker APIs and checks volume persistence/restart. The smoke test uses ephemeral secrets and certificates and removes its own isolated project volumes. This is deployment verification, not real CDC workload validation.
