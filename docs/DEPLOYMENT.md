# DataSyncPilot V0.4 deployment and execution placement

## Supported deployment layouts

| Layout | How | Checkpoint ownership |
| --- | --- | --- |
| Standalone | one controller JVM with embedded MiniCluster | controller local disk |
| Single host, separated processes | controller + one or more Worker JVMs on different loopback ports/directories | each worker's local disk |
| Multiple hosts | one controller, statically configured independent Workers over HTTPS | assigned worker's local disk |
| External Flink | existing direct submission to a remote Flink cluster for compatible connectors | external cluster/operator |

All use Java 17 and the same build. Install the full packaged runtime (application JAR, target/runtime-libs, target/capture-worker including its lib, deployment scripts, and authorized vendor JARs). No Maven/network needed at run time. The connector-only JAR is not a runnable distribution. Use `mvn -B -ntp clean verify` in the build environment. Licensed DM8/Kingbase capture remains inside the independent Worker JVM's embedded Flink with parallelism 1; it cannot be submitted directly to an external Flink cluster. TiDB snapshot handoff mode is not enabled on independent workers.

### Standalone

```sh
export CDC_ADMIN_INITIAL_PASSWORD='replace-with-a-strong-unique-secret'
bash deploy/start.sh standalone 18080 data
```

The console defaults to localhost. Keep its data directory private and expose only via a trusted management network/reverse proxy. Windows: set the same environment variable and run `deploy\\start.bat standalone 18080 data`.

### One host, separated Worker processes

Run each worker in its own terminal/service, with a unique ID, token, port, data directory and JVM heap:

```sh
export CDC_WORKER_ID=local-worker
export CDC_WORKER_TOKEN="$(openssl rand -hex 32)"
export CDC_WORKER_CAPACITY=2
export CDC_JVM_HEAP=4g
# Securely provision this token into the controller's DSP_LOCAL_WORKER_TOKEN variable.
bash deploy/start.sh worker 18081 worker-data-local
```

Create a private copy of config/worker-nodes.example.json. Remove entries not used. Set CDC_WORKER_NODES_FILE to the file's path, and provide each referenced tokenEnv variable in the controller's environment. Start controller with `bash deploy/start.sh master 18080 data`. Repeat with another ID, token, port and data directory to add another process. Windows uses `deploy\\start.bat worker 18081 worker-data-local` and `deploy\\start.bat master 18080 data`. The same host still shares CPU, RAM and storage; set limits according to actual capacity.

### Multiple hosts

Install the same runtime on each host. Worker HTTP always binds to 127.0.0.1; never expose unencrypted Worker traffic to LAN/WAN. Use the nginx TLS example on each Worker host (replace DNS, IP allowlist and certificate paths). Configure the master HTTPS URLs and provision a distinct strong token per node. Import the private CA into a dedicated Java truststore and set JAVA_TOOL_OPTIONS on master to the truststore path/password using protected service configuration; never disable hostname/certificate validation. Allow only the controller's private IP at firewall and proxy. Reverse proxy must not log request bodies or Authorization. Do not put tokens/passwords into Git or shell history. The controller sends actual connection credentials to the selected trusted worker, which stores them using the existing encrypted PlatformStore mechanism. Protect the worker data directory and encryption key together.

systemd examples in deploy/ use an unprivileged service account, protected EnvironmentFile (0600), dedicated state directories and control-group process cleanup. Create/chown the directories before enabling units. For air-gapped installations transfer the same verified build and dependencies; the examples do not install system packages or certificates automatically.

### Scheduling and status

In the task editor leave both placement fields blank for embedded execution; choose AUTO or a named Worker for independent execution, or enter an external Flink host:port. These placements are mutually exclusive; only administrators change worker/external placement or start remote tasks. Worker availability is probed on demand by authenticated HTTP, up to 32 configured endpoints; first placement selects the smallest active/capacity ratio among online nodes with free slots. This is a task-count limit, not CPU/memory scheduling. Subsequent starts use the same pinned Worker. Each Worker enforces its own capacity (including stopping executions). The console displays Worker identity and UNKNOWN when the result cannot be confirmed.

The master writes a durable assignment and unique attempt ID before sending a start. Workers record the attempt before launch and reject duplicate active starts. Both use exclusive process locks and atomically replaced files. Master restart does not intentionally stop independent Workers; the next status query recovers current status by attempt. Worker restart ends its embedded Flink JVM; operator explicitly starts again on the same node to restore retained local checkpoint. No automatically replayed dispatch. Stop, reset and delete require confirmed terminal state; delete keeps a worker assignment tombstone and old checkpoint. Repair approval treats UNKNOWN as active and blocks repairs where applicable.

### Failure handling and migration

- Network loss / ambiguous start / lost worker disk / missing node configuration: UNKNOWN, no automatic failover or duplicate start. Restore connectivity to the same trusted node, verify process and checkpoint. A successful response from a different node ID is not accepted.
- Direct external Flink submission: master persists a guard before submission and the job ID after acceptance. Remote client errors are not terminal evidence. After controller restart an administrator must verify old Flink jobs in the external cluster and explicitly confirm they stopped before releasing an unknown guard. No automatic remote checkpoint restore; this mode retains the earlier external checkpoint limitations. Stop pre-upgrade jobs before upgrading (they have no guard record).
- Migration between worker hosts is deliberately not automatic: checkpoint files can contain absolute state handles; a heartbeat timeout does not fence an old writer. Stop/fence the old job, verify target state and perform a controlled new task/rebaseline, or follow a validated Flink state migration procedure. Do not edit assignment JSON to force reassignment. A new task ID prevents accidentally resuming stale checkpoints on a different node. No distributed sink fencing or shared checkpoint relocation provided.
- Only one controller may manage a pool; only one Worker process per data directory. Do not point multiple controllers at the same database routes or reuse a worker token between controllers. Local filesystem locks are not a distributed consensus system. Back up controller state, worker state, encryption keys and checkpoints. Keep data directories separate; do not share directories over NFS/SMB without validating locking and atomic writes.

## Verification scope

Unit tests exercise the actual loopback Worker HTTP endpoint (auth, persisted attempts), simulated two-worker selection, lost start response, controller restart, offline pinned node, direct remote guard ownership and endpoint validation. These are not real multi-host CDC or performance acceptance. Execute docs/INTEGRATION_TESTS.md against licensed source and target and add real process kill/restart on each deployment layout before production. Next gates: dynamic registration/heartbeats, durable detailed monitoring, resource telemetry, process-level remote CDC integration, shared-state validated migration and external fencing/HA.

The regular Linux/Windows CI also launches the packaged controller and two worker JVMs in isolated temporary directories, probes authenticated worker endpoints and controller health, and verifies a worker can be restarted while the other remains reachable. This is a process smoke test, not a CDC data correctness test. To create a transportable offline runtime archive after verify, run `python deploy/package-runtime.py`; the generated ZIP and SHA-256 file are in `target/dist/`. Vendor capture jars, credentials, state and Java itself are deliberately not bundled. Extract the ZIP with a trusted tool and use `bash deploy/start.sh` or `deploy\\start.bat`.
