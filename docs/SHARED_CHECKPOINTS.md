# V0.4.2 shared checkpoint storage (opt-in)

Default behavior is unchanged. The execution JVM (embedded controller or independent worker) can instead use a dedicated Flink filesystem URI:
- mounted filesystem: file:///mnt/datasyncpilot/checkpoints (same absolute mount path on any prospective recovery host; actual mount verification required)
- HDFS: hdfs://namenode:8020/datasyncpilot/checkpoints
- S3-compatible storage: s3://bucket/datasyncpilot/checkpoints or the scheme of the selected Flink plugin.

Set CDC_SHARED_CHECKPOINT_URI and CDC_SHARED_CHECKPOINT_ID (unique 16–128 character alphanumeric, dash or underscore). Pre-provision the root/prefix and put a plain text object/file named .datasyncpilot-store-id there, containing exactly that ID. Never place other applications' state there. Every task has its own <store-id>/<task-id>/ namespace. A missing or different identity marker, local history, unexpected existing remote directory, missing fingerprint, changed fingerprint or missing completed checkpoint on a previously bound execution stops the job instead of silently starting from latest-offset or local disk. Initial failed jobs without a completed checkpoint also require deliberate recovery/rebaseline. Existing local checkpoints are not moved automatically.

Install the matching Flink 2.2.0 filesystem plugin(s) under FLINK_PLUGINS_DIR, with each plugin in its own subdirectory; HDFS also requires compatible Hadoop configuration and authentication. For S3/MinIO choose a compatible plugin, use TLS, private CA trust and restricted credentials from the plugin's credential provider (do not embed credentials in the URI or properties). CDC_CHECKPOINT_FS_PROPERTIES can point to a protected Java properties file containing supported filesystem configuration, for example:
```properties
s3.endpoint=https://minio.example.internal:9000
s3.path.style.access=true
```
See https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/deployment/filesystems/s3/ for plugin specifics. The plugin is not yet bundled; mount the plugin/config directories into Docker and pass env vars to the execution JVM. Root URI is per execution JVM, not per task. All embedded jobs within a JVM use the same filesystem configuration. Do not set it globally on existing workers with local checkpoint history without planning migration.

The controller/worker stores a local shared-position.binding file; losing it does not authorize automatic restore from an existing remote task directory. Back up local ledger and binding along with remote objects. Reset refuses to delete shared state; deleting a task preserves shared binding/state and worker assignment. Disable bucket lifecycle expiry of referenced state; manually planned retention and recovery only. A nonempty metadata file is a candidate, not proof that all state handles exist; actual Flink restore must succeed. This is a storage adapter, not a distributed lock, sink fencing or cross-node migration protocol. Keep single-master ownership and the existing pin.

## Trusted node reload
The configured CDC_WORKER_NODES_FILE is the only registry source. A host administrator may add a node using a unique ID, HTTPS endpoint (loopback HTTP only) and a token environment variable already present in the master JVM. Save the file atomically and POST /api/workers/reload as ADMIN (or use console action). New nodes appear on the next probe. Endpoint and token-variable identity for known IDs are durably retained; changing them or removing a node with any retained assignment fails closed. No request-body URLs/tokens, no unauthenticated self-registration. Initial upgrade trusts the existing OS configuration, so verify it before upgrading. Token rotation requires a controlled service restart. If a bind-mounted file is replaced on the host, mount the containing directory or recreate the controller to see the new inode.

Tests cover file:// shared adapter selection, identity/fingerprint refusal, no fallback and registry reload. They do not validate real HDFS/MinIO state restore or concurrent ownership. Run a real process-kill test on the same worker and compare target data after restore before enabling production. Separate operator-controlled migration, distributed fencing and HA are still planned.

Linux CI has a separate MinIO adapter integration job. It downloads the matching official Flink plugin into a temporary plugin directory, starts an isolated MinIO test container and exercises real object writes, listing, marker/identity validation and restore-path selection. The fixture metadata is synthetic; this is not yet a successful restore of a real running CDC job. The HDFS integration and true Flink state restoration remain unverified. Never use the test container configuration in production.
