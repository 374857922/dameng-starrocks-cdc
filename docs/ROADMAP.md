# DataSyncPilot roadmap

V0.2 stabilization — initial work: bootstrap credentials, loopback listener, checkpoint preservation, cross-job selection, capture heap/queue limits, repeatable CI. Not a production certification.

## Remaining acceptance gates
- LOB: STRICT default and opt-in experimental SCN_LOOKUP implemented. Verify vendor event commit SCN, historical flashback, literal markers, repeated updates in one transaction, concurrent deletes, multibyte LOB and BLOB in real DM8.
- JDBC: keyless schemas rejected by default; explicit YAML/UI opt-in implemented. Physical target primary-key check added at CreateTableEvent; verify driver metadata compatibility, duplicate/reorder recovery and configuration migration.
- Dead letters: fail-stop quarantine v2 and read-only inspection implemented; direct replay blocked. Stable source ordering/version-aware automated repair remains open (legacy v1 cannot prove ordering). Test checkpoint recovery and source reconciliation with no competing writers.
- Checkpoints: validate actual metadata and referenced state on restore; test previous valid checkpoint fallback; implement explicit versioned lifecycle and disk retention without moving absolute state handles.
- Kingbase: investigate multi-batch durable acknowledgements without advancing replication slot ahead of completed checkpoints.
- Security: bounded in-flight login attempts, request size/time limits, log/DLQ redaction, trusted proxy deployment, key rotation and dependency/SBOM review.
- Integration: real JDBC MySQL/Postgres CI services and opt-in DM8/Kingbase/SQL Server acceptance suite added; opt-in real domestic CDC process-kill/checkpoint/parity harness added. Execute it on licensed source/StarRocks environments; DDL matrix, network fault injection and 72-hour soak remain. See docs/INTEGRATION_TESTS.md.
- V0.3: streaming composite-key/LOB reconciliation, bounded report, stale-preview validation and post-repair verification implemented; real-database tests added. V0.3.1 adds bounded durable report summaries, rolling-window read-only schedules, two-person approval and single-use repair plans. True CDC-offset incremental reconciliation, cross-database consistent cut, multi-controller lease, notification delivery and safe deletion remain.
- V0.4: single JVM / independent Worker / multi-host Worker pool / external Flink placement, bounded worker probing, durable pin/attempt ledger and unknown-job guards implemented. V0.4.1: periodic authenticated node health cache, resource metrics, persistent maintenance/admission drain, Docker standalone and TLS worker deployment templates. V0.4.2: optional Flink shared filesystem checkpoint URI, strict store identity and no fallback, administrator-controlled trusted registry reload. Actual MinIO/HDFS restore tests, self-registration, resource-aware admission, fenced failover and multi-controller HA remain.
- V1.0: offline Linux/Windows/ARM64 packaging, dependency license validation, upgrade/rollback runbook.

Never report a connector as verified based only on a factory-loading test.

V0.4.3 foundation: real stateful shared-checkpoint restore test and PostgreSQL transaction-bound lease/epoch primitive (not wired to dispatch/sink). No automatic migration or multi-controller HA until target-specific fencing and checkpoint recovery are validated.

V0.4.4: opt-in managed PostgreSQL-only fenced JDBC jobs, lease renewal/loss cancellation, actual stale writer/metadata rejection tests. No automatic migration, no StarRocks/other dialect fences, no cross-controller consensus. Validate actual source connector recovery and controlled failover before expanding.

V0.4.5: administrator-driven stopped-worker migration protocol, predecessor attempt CAS, checkpoint metadata proof and durable migration intent with retry. No offline takeover or automatic failover. Real cross-process CDC migration and StarRocks fencing remain.

V0.4.6: bounded JDBC event payload/batch, writer telemetry, unknown commit fail-stop, bounded local checkpoint scan, real JDBC concurrent stress/LOB/disconnect/soak with configurable volume; bulk domestic CDC acceptance harness with bounded-memory digest. Million/10M, licensed DM/Kingbase/StarRocks and 24h production-scale testing are not yet certified.


V0.5 / V1.0 intranet readiness: Spotless (Palantir) + Enforcer + SpotBugs static checks; StarRocks epoch-scoped Stream Load fencing (`StarRocksFencing`) + FE `SHOW LOAD` / `CANCEL LOAD` ops API & UI; multi-source no-binlog JDBC batch sync (`MySQL` / `PostgreSQL` / `KingbaseES` / `DM8` / `SQL Server` / `Oracle` -> `MySQL` / `PostgreSQL` / `StarRocks`) with bounded worker pool, Dry-Run DDL preview, Cron preview, and multi-table batch scheduling; pluggable `PlatformStateRepository` (atomic File + PostgreSQL CAS), multi-controller Active/Standby HA (`ControllerLeaderElection` + `/api/ready` + PostgreSQL shared SHA-256 `SessionStore`, verified live in Docker Compose failover); `TrustedProxyResolver`, zero-downtime `CryptoUtils` key rotation, pure-intranet `/metrics`, Docker inbox directory watch CSV/XLSX auto-import, and native ES Module UI + dynamic multi-layer modal stack.
