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


## Multi-Controller HA (Active / Standby) & Air-Gapped Intranet Deployment

For government intranet production deployments requiring active/standby controller failover with zero external network dependencies, use `deploy/compose.ha.yaml` together with `deploy/ha-nginx.conf.example` and `deploy/postgres-platform-store.sql`.

### 1. Metadata, Lease & Shared Session Schema (PostgreSQL)
Initialize `deploy/postgres-platform-store.sql` once in the metadata PostgreSQL database. It creates:
- `public.datasyncpilot_platform_state`: shared AES-256-GCM encrypted platform configuration with optimistic CAS `version`.
- `public.datasyncpilot_task_lease`: DB-clock (`clock_timestamp()`) monotonic epoch lease table shared by controller leader election and StarRocks/PostgreSQL task fencing.
- `public.datasyncpilot_sessions`: SHA-256 hashed Bearer session table (no plaintext tokens stored) so administrators stay logged in seamlessly across active/standby failover.

### 2. Key Environment Variables
| Variable | Purpose | Default |
| :--- | :--- | :--- |
| `CDC_META_DB_URL` / `USER` / `PASSWORD` | Enable PostgreSQL shared metadata, HA leases, StarRocks fencing, and shared sessions | Unset (local JSON file) |
| `CDC_HA_ENABLED` | Enable active/standby controller leader election (`true`/`false`) | `false` |
| `CDC_CONTROLLER_ID` | Unique node identifier reported in `/api/health` and `/api/ready` | Auto-generated |
| `CDC_HA_LEASE_TTL_SECONDS` | Leader lease TTL in seconds (5–180); failover occurs after TTL expiry | `20` |
| `CDC_TRUSTED_PROXIES` | Comma-separated IP/CIDR whitelist for trusted intranet Nginx/SLB `X-Forwarded-For` parsing | Unset (direct peer IP only) |
| `CDC_MASTER_KEY` / `CDC_MASTER_KEY_PREVIOUS` | AES-256-GCM master key and optional previous key for zero-downtime transparent re-encryption | Auto-generated `.master.key` |
| `CDC_INBOX_ROOT` | Container mount path for scheduled CSV/XLSX directory watch auto-import | `/opt/datasyncpilot/inbox` |
| `CDC_JDBC_BATCH_WORKERS` | Bounded concurrent worker threads for no-binlog JDBC batch sync (1–8) | `2` |

### 3. Probes, Intranet Metrics & Offline Transfer
- **Liveness**: `GET /api/health` (HTTP `200`, includes `haEnabled`, `controllerRole`, `controllerNodeId`, `controllerEpoch`).
- **Readiness / HA Routing**: `GET /api/ready` (HTTP `200` on active `LEADER`, HTTP `503` on `STANDBY`; standby nodes reject mutating requests with HTTP `503`).
- **Intranet Prometheus Metrics**: `GET /metrics` (Prometheus 0.0.4 text format, zero external dependencies).
- **Offline Image Export/Import**:
  ```bash
  python3 deploy/package-runtime.py
  unzip -q target/dist/datasyncpilot-runtime.zip -d /tmp/dsp-ctx
  docker build -t datasyncpilot:v1.0 -f deploy/Dockerfile /tmp/dsp-ctx/datasyncpilot
  docker save datasyncpilot:v1.0 | gzip > datasyncpilot-v1.0.tar.gz
  # On air-gapped intranet host:
  docker load -i datasyncpilot-v1.0.tar.gz
  docker compose -f deploy/compose.ha.yaml up -d
  ```
